package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"testing"
	"time"

	"signalproof/app/alert"
	"signalproof/app/market"
)

// TestEngineMatchesAReferenceModel replays random ticks through the engine and through a
// small, independent model of the task's semantics, with a kill -9 in the middle, and
// requires the exact same alerts: same rule, symbol and triggered_at, nothing missing,
// nothing extra, nothing twice.
//
// The model is written from the task, not from the engine:
//   - a rule fires per symbol when its condition goes from false to true (it starts false);
//   - crosses_above is prev.L <= prev.R && cur.L > cur.R, where prev is the symbol's previous
//     tick, also one that arrived before the rule existed;
//   - every branch of all/any is evaluated on every tick.
//
// Rules nest all/any up to depth 4 over all six operators; integer prices make ties common;
// equal timestamps occur; half the rules are added mid-stream, after the restart.
func TestEngineMatchesAReferenceModel(t *testing.T) {
	for seed := uint64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) { referenceRun(t, seed) })
	}
}

type refRule struct {
	id, user string
	symbols  []string
	cond     map[string]any
}

func referenceRun(t *testing.T, seed uint64) {
	rnd := rand.New(rand.NewPCG(seed, 7))
	h := newHarness(t, filepath.Join(t.TempDir(), "ref.db"))
	syms := []string{"EVAL:A", "EVAL:B", "EVAL:C"}
	users := []string{"u1", "u2", "u3"}
	ops := []string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"}

	operand := func() map[string]any {
		if rnd.IntN(2) == 0 {
			return map[string]any{"price": map[string]any{}}
		}
		return map[string]any{"value": float64(96 + rnd.IntN(9))}
	}
	var node func(depth int) map[string]any
	node = func(depth int) map[string]any {
		if depth >= 4 || rnd.IntN(100) < 45 {
			l, r := operand(), operand()
			if _, ok := l["price"]; !ok {
				if _, ok := r["price"]; !ok {
					l = map[string]any{"price": map[string]any{}}
				}
			}
			if rnd.IntN(2) == 0 {
				l, r = r, l
			}
			return map[string]any{"left": l, "op": ops[rnd.IntN(len(ops))], "right": r}
		}
		kids := make([]any, 1+rnd.IntN(3))
		for i := range kids {
			kids[i] = node(depth + 1)
		}
		return map[string]any{[]string{"all", "any"}[rnd.IntN(2)]: kids}
	}

	var rules []refRule
	addRules := func(n int) {
		for range n {
			r := refRule{user: users[rnd.IntN(len(users))], cond: node(0)}
			perm := rnd.Perm(len(syms))
			for _, i := range perm[:1+rnd.IntN(2)] {
				r.symbols = append(r.symbols, syms[i])
			}
			body, _ := json.Marshal(map[string]any{"name": "ref", "symbols": r.symbols, "condition": r.cond})
			r.id = h.rule(r.user, string(body))
			rules = append(rules, r)
		}
	}

	type key struct{ rule, sym string }
	type fired struct {
		rule, sym string
		at        time.Time
	}
	want := map[fired]int{} // equal timestamps can fire, reset and fire again at one instant
	active := map[key]bool{}
	last := map[string]*float64{}
	price := map[string]float64{"EVAL:A": 100, "EVAL:B": 100, "EVAL:C": 100}
	clock := map[string]time.Duration{}

	batch := func(n int) {
		ticks := make([]market.Tick, 0, n)
		for range n {
			s := syms[rnd.IntN(len(syms))]
			price[s] = min(106, max(94, price[s]+float64(rnd.IntN(5)-2)))
			clock[s] += []time.Duration{0, 250 * time.Millisecond, time.Second, 7 * time.Second}[rnd.IntN(4)]
			tk := tick(s, price[s], clock[s])
			ticks = append(ticks, tk)
			for _, r := range rules {
				for _, rs := range r.symbols {
					if rs != s {
						continue
					}
					k := key{r.id, s}
					now := refEval(r.cond, price[s], last[s])
					if now && !active[k] {
						want[fired{r.id, s, tk.Time}]++
					}
					active[k] = now
				}
			}
			p := price[s]
			last[s] = &p
		}
		h.send(ticks...)
	}

	addRules(40)
	for range 12 {
		batch(25)
	}
	h = h.restart() // kill -9: everything in memory is gone
	addRules(40)
	for range 20 {
		batch(25)
	}

	got := map[fired]int{}
	for _, u := range users {
		as, err := alert.NewRepository(h.db).List(context.Background(), u, time.Time{}, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range as {
			got[fired{a.RuleID, a.Symbol, a.TriggeredAt.UTC()}]++
		}
	}
	conds := map[string]map[string]any{}
	for _, r := range rules {
		conds[r.id] = r.cond
	}
	bad := 0
	total := 0
	for f, n := range want {
		total += n
		if got[f] != n && bad < 5 {
			bad++
			c, _ := json.Marshal(conds[f.rule])
			t.Errorf("alert %s %s at %s: engine fired %d, reference %d, for %s", f.rule, f.sym, f.at.Format(time.RFC3339Nano), got[f], n, c)
		}
	}
	for f, n := range got {
		if want[f] == 0 && bad < 10 {
			bad++
			c, _ := json.Marshal(conds[f.rule])
			t.Errorf("unexpected alert %s %s at %s (x%d) for %s", f.rule, f.sym, f.at.Format(time.RFC3339Nano), n, c)
		}
	}
	if total < 100 {
		t.Fatalf("only %d expected alerts: the run is too small to mean much", total)
	}
	t.Logf("%d rules, %d alerts, identical to the reference", len(rules), total)
}

// refEval is the reference: plain recursion, no state but the previous price.
func refEval(n map[string]any, cur float64, prev *float64) bool {
	for _, g := range []string{"all", "any"} {
		kids, ok := n[g].([]any)
		if !ok {
			continue
		}
		res := make([]bool, len(kids)) // every branch is evaluated
		for i, k := range kids {
			res[i] = refEval(k.(map[string]any), cur, prev)
		}
		for _, r := range res {
			if g == "all" && !r {
				return false
			}
			if g == "any" && r {
				return true
			}
		}
		return g == "all"
	}
	val := func(o any, p float64) float64 {
		m := o.(map[string]any)
		if v, ok := m["value"].(float64); ok {
			return v
		}
		return p
	}
	l, r := val(n["left"], cur), val(n["right"], cur)
	switch n["op"] {
	case "gt":
		return l > r
	case "gte":
		return l >= r
	case "lt":
		return l < r
	case "lte":
		return l <= r
	}
	if prev == nil {
		return false
	}
	pl, pr := val(n["left"], *prev), val(n["right"], *prev)
	if n["op"] == "crosses_above" {
		return pl <= pr && l > r
	}
	return pl >= pr && l < r
}
