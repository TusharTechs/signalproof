package condition

import (
	"fmt"
	"strings"
	"testing"
)

func TestEveryOperatorAtItsBoundary(t *testing.T) {
	p := func(l, r float64) *Pair { return &Pair{L: l, R: r} }
	for _, c := range []struct {
		op   string
		prev *Pair
		cur  Pair
		want bool
	}{
		{"gt", nil, Pair{2, 1}, true}, {"gt", nil, Pair{1, 1}, false},
		{"gte", nil, Pair{1, 1}, true}, {"gte", nil, Pair{0.999, 1}, false},
		{"lt", nil, Pair{0, 1}, true}, {"lt", nil, Pair{1, 1}, false},
		{"lte", nil, Pair{1, 1}, true}, {"lte", nil, Pair{1.001, 1}, false},
		// a crossing starts at or below (above) the line and ends strictly beyond it
		{"crosses_above", p(1, 1), Pair{1.1, 1}, true},
		{"crosses_above", p(0.9, 1), Pair{1.1, 1}, true},
		{"crosses_above", p(0.9, 1), Pair{1, 1}, false}, // touching is not crossing
		{"crosses_above", p(1.1, 1), Pair{1.2, 1}, false},
		{"crosses_above", nil, Pair{1.2, 1}, false}, // no previous observation
		{"crosses_below", p(1, 1), Pair{0.9, 1}, true},
		{"crosses_below", p(1.1, 1), Pair{1, 1}, false},
		{"crosses_below", nil, Pair{0.9, 1}, false},
		// the line itself can move: price vs an indicator
		{"crosses_above", p(10, 11), Pair{10, 9}, true},
	} {
		if got := operators[c.op](c.prev, c.cur); got != c.want {
			t.Errorf("%s prev=%v cur=%v = %v, want %v", c.op, c.prev, c.cur, got, c.want)
		}
	}
}

func nested(depth int) string {
	leaf := `{"left":{"price":{}},"op":"gt","right":{"value":1}}`
	return strings.Repeat(`{"all":[`, depth) + leaf + strings.Repeat(`]}`, depth)
}

func TestDeepNestingUpToTheLimit(t *testing.T) {
	c, err := Parse([]byte(nested(maxDepth)))
	if err != nil {
		t.Fatalf("depth %d: %v", maxDepth, err)
	}
	if got := run(c, &State{}, 2, 0, 2); !eq(got, []bool{true, false, true}) {
		t.Errorf("a deeply nested rule fires %s", fmtBools(got))
	}
	if _, err := Parse([]byte(nested(maxDepth + 1))); err == nil || !strings.Contains(err.Error(), "deeper than") {
		t.Errorf("depth %d: err = %v, want a depth limit", maxDepth+1, err)
	}
}

func TestErrorPathsPointIntoTheTree(t *testing.T) {
	for _, c := range []struct{ cond, want string }{
		{`{"all":[{"any":[{"left":{"price":{}},"op":"gt","right":{"value":1}},{"left":{"price":{}},"op":"gt"}]}]}`, "condition.all[0].any[1]"},
		{`{"any":[{"left":{"price":{}},"op":"gt","right":{"value":"1"}}]}`, "condition.any[0].right"},
		{`{"all":[{"left":{"price":{"x":1}},"op":"gt","right":{"value":1}}]}`, "condition.all[0].left"},
	} {
		_, err := Parse([]byte(c.cond))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want the path %q", c.cond, err, c.want)
		}
	}
}

func TestOperandShapesAreChecked(t *testing.T) {
	for _, c := range []struct{ operand, want string }{
		{`{"price":{"symbol":"X"}}`, "takes no parameters"},
		{`{"price":3}`, "empty object"},
		{`{"value":"1.2"}`, "must be a number"},
		{`{"field":"earnings"}`, "endpoint and a key"},
		{`{"field":"earnings..surprise"}`, "empty segment"},
		{`{"field":""}`, "path string"},
		{`{"price":{},"value":1}`, "exactly one key"},
		{`[1]`, "must be an object"},
	} {
		cond := fmt.Sprintf(`{"left":%s,"op":"gt","right":{"value":1}}`, c.operand)
		_, err := Parse([]byte(cond))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want it to mention %q", c.operand, err, c.want)
		}
	}
}

func TestValuesHoldOperandsButNotConstants(t *testing.T) {
	c := mustParse(t, `{"all":[{"left":{"price":{}},"op":"gt","right":{"value":10}},{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":40}}]}`)
	res := c.Evaluate(&fakeEnv{price: 11, has: true, inds: map[string]float64{"rsi": 35}}, &State{})
	if !res.Fired || res.Values["price"] != 11 || len(res.Values) != 2 {
		t.Fatalf("values = %v fired=%v, want price and the rsi, no constants", res.Values, res.Fired)
	}
	for k := range res.Values {
		if strings.HasPrefix(k, "value(") {
			t.Errorf("constant %s in values", k)
		}
	}
}

func TestChangedOnlyWhenActiveFlips(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"gt","right":{"value":10}}`)
	st := &State{}
	var changed []bool
	for _, p := range []float64{9, 11, 12, 9, 8, 11} {
		changed = append(changed, c.Evaluate(&fakeEnv{price: p, has: true}, st).Changed)
	}
	if want := []bool{false, true, false, true, false, true}; !eq(changed, want) {
		t.Errorf("changed = %s, want %s: state is written only when it flips", fmtBools(changed), fmtBools(want))
	}
	if st.Gen != 2 {
		t.Errorf("gen = %d, want 2 firings", st.Gen)
	}
}

func TestIndicatorsAndFieldsAreListedOnce(t *testing.T) {
	c := mustParse(t, `{"any":[
		{"left":{"indicator":{"name":"sma","interval":"1day","time_period":20}},"op":"lt","right":{"price":{}}},
		{"left":{"indicator":{"name":"sma","interval":"1day","time_period":20}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1day","time_period":50}}},
		{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"field":"earnings.earnings.0.surprise_prc"}}]}`)
	if n := len(c.Indicators()); n != 2 {
		t.Errorf("indicators = %v, want sma20 and sma50 once each", c.Indicators())
	}
	if f := c.Fields(); len(f) != 1 || f[0] != "earnings.earnings.0.surprise_prc" {
		t.Errorf("fields = %v", f)
	}
	if c.Mode != ModeDaily {
		t.Errorf("mode = %s, want daily", c.Mode)
	}
}

func TestEachComparisonKeepsItsOwnCrossingState(t *testing.T) {
	// Two crossings of different lines in one any: each must remember its own previous pair.
	c := mustParse(t, `{"any":[{"left":{"price":{}},"op":"crosses_above","right":{"value":10}},{"left":{"price":{}},"op":"crosses_above","right":{"value":20}}]}`)
	got := run(c, &State{}, 5, 15, 5, 25)
	// 15 crosses 10; back to 5 re-arms; 25 crosses both lines at once: one firing
	if want := []bool{false, true, false, true}; !eq(got, want) {
		t.Errorf("got %s want %s", fmtBools(got), fmtBools(want))
	}
}
