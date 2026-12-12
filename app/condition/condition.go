// Package condition parses, validates and evaluates rule conditions.
// The same evaluator runs on stream ticks, eval ticks and daily candles.
package condition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"signalproof/app/indicator"
)

// Mode says which data drives a rule.
type Mode string

const (
	ModeStream Mode = "stream" // evaluated on every tick
	ModeDaily  Mode = "daily"  // evaluated on closed daily candles
	ModeNews   Mode = "news"   // fires once per fresh news item of a symbol
)

// Node is a parsed condition: a group (all/any), a comparison, or a news watch.
type Node struct {
	All   []*Node
	Any   []*Node
	News  *News
	Left  Operand
	Op    string
	Right Operand
	id    int // comparison index in depth-first order, keys per-comparison state
}

// Condition is a validated condition tree.
type Condition struct {
	Root        *Node
	Mode        Mode
	comparisons int
}

// Parse validates raw JSON and returns a condition. Errors say where and what to fix.
func Parse(raw json.RawMessage) (*Condition, error) {
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, fmt.Errorf(`condition is required: {"left": ..., "op": ..., "right": ...} or {"all": [...]} or {"any": [...]}`)
	}
	c := &Condition{}
	root, err := c.parseNode(raw, "condition", 0)
	if err != nil {
		return nil, err
	}
	c.Root = root
	if err := c.resolveMode(); err != nil {
		return nil, err
	}
	return c, nil
}

const maxDepth = 1000

func (c *Condition) parseNode(raw json.RawMessage, path string, depth int) (*Node, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("%s: nesting is deeper than %d levels", path, maxDepth)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("%s: must be an object with \"all\", \"any\" or \"left\"/\"op\"/\"right\"", path)
	}
	if body, ok := obj["news"]; ok {
		return parseNews(body, obj, path, depth)
	}
	for _, group := range []string{"all", "any"} {
		body, ok := obj[group]
		if !ok {
			continue
		}
		if len(obj) != 1 {
			return nil, fmt.Errorf("%s: %q must be the only key in its object", path, group)
		}
		var items []json.RawMessage
		if err := json.Unmarshal(body, &items); err != nil {
			return nil, fmt.Errorf("%s.%s: must be an array of conditions", path, group)
		}
		if len(items) == 0 {
			return nil, fmt.Errorf("%s.%s: must contain at least one condition", path, group)
		}
		nodes := make([]*Node, 0, len(items))
		for i, it := range items {
			n, err := c.parseNode(it, fmt.Sprintf("%s.%s[%d]", path, group, i), depth+1)
			if err != nil {
				return nil, err
			}
			nodes = append(nodes, n)
		}
		if group == "all" {
			return &Node{All: nodes}, nil
		}
		return &Node{Any: nodes}, nil
	}
	for k := range obj {
		if k != "left" && k != "op" && k != "right" {
			return nil, fmt.Errorf("%s: unknown key %q, a comparison has only \"left\", \"op\", \"right\"", path, k)
		}
	}
	n := &Node{}
	var opRaw json.RawMessage
	var ok bool
	if opRaw, ok = obj["op"]; !ok {
		return nil, fmt.Errorf("%s: missing \"op\", one of: %s", path, operatorNames())
	}
	if err := json.Unmarshal(opRaw, &n.Op); err != nil {
		return nil, fmt.Errorf("%s.op: must be a string, one of: %s", path, operatorNames())
	}
	if _, ok := operators[n.Op]; !ok {
		return nil, fmt.Errorf("%s.op: unknown operator %q, expected one of: %s", path, n.Op, operatorNames())
	}
	for _, side := range []string{"left", "right"} {
		body, ok := obj[side]
		if !ok {
			return nil, fmt.Errorf("%s: missing %q operand", path, side)
		}
		o, err := parseOperand(body)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", path, side, err)
		}
		if side == "left" {
			n.Left = o
		} else {
			n.Right = o
		}
	}
	n.id = c.comparisons
	c.comparisons++
	return n, nil
}

// resolveMode decides stream vs daily and validates intervals and indicators for that mode.
func (c *Condition) resolveMode() error {
	if c.Root.News != nil {
		c.Mode = ModeNews
		return nil
	}
	intervals := map[string]bool{}
	c.Walk(func(o Operand) {
		if iv := o.Interval(); iv != "" {
			intervals[iv] = true
		}
	})
	c.Mode = ModeStream
	if intervals[indicator.DailyInterval] {
		c.Mode = ModeDaily
		if len(intervals) > 1 {
			return fmt.Errorf("condition mixes 1day with intraday intervals %s: a rule is either daily (1day indicators, field) or stream (1min, 5min, 1h ...)", sortedKeys(intervals))
		}
	}
	var err error
	c.Walk(func(o Operand) {
		io, ok := o.(IndicatorOperand)
		if !ok || err != nil {
			return
		}
		spec := io.Spec()
		if c.Mode == ModeDaily {
			err = indicator.ValidateDaily(spec) // any API indicator works on daily candles
			return
		}
		if _, ok := indicator.StreamIntervals[spec.Interval]; !ok {
			err = fmt.Errorf("indicator %s: unsupported interval %q, supported: %s on the stream, 1day for daily rules", spec.Name, spec.Interval, indicator.StreamIntervalNames())
			return
		}
		if e := indicator.ValidateStream(spec); e != nil {
			err = e
		}
	})
	return err
}

// Walk visits every operand in the tree.
func (c *Condition) Walk(fn func(Operand)) {
	var walk func(n *Node)
	walk = func(n *Node) {
		for _, ch := range n.All {
			walk(ch)
		}
		for _, ch := range n.Any {
			walk(ch)
		}
		if n.Left != nil {
			fn(n.Left)
			fn(n.Right)
		}
	}
	walk(c.Root)
}

// Indicators returns the distinct indicator specs the condition needs.
func (c *Condition) Indicators() []indicator.Spec {
	seen := map[string]bool{}
	var out []indicator.Spec
	c.Walk(func(o Operand) {
		if io, ok := o.(IndicatorOperand); ok {
			s := io.Spec()
			if !seen[s.Key()] {
				seen[s.Key()] = true
				out = append(out, s)
			}
		}
	})
	return out
}

// Fields returns the distinct fundamentals paths the condition reads.
func (c *Condition) Fields() []string {
	seen := map[string]bool{}
	var out []string
	c.Walk(func(o Operand) {
		if fo, ok := o.(FieldOperand); ok && !seen[fo.Path()] {
			seen[fo.Path()] = true
			out = append(out, fo.Path())
		}
	})
	return out
}

// State is the per (rule, symbol) evaluation state. It is persisted so that
// firing is exactly-once across restarts.
type State struct {
	Active bool          `json:"active"` // condition was true at the last evaluation
	Gen    int64         `json:"gen"`    // number of firings so far; part of the alert id
	Prev   map[int]*Pair `json:"prev,omitempty"`
	// Cursor is the last observation evaluated when it is not implied by the input
	// order, e.g. the date of the last daily candle a daily rule has seen.
	Cursor string `json:"cursor,omitempty"`
	// Seen holds ids of news items already alerted on (news rules only, most recent last).
	Seen []string `json:"seen,omitempty"`
}

// Result of evaluating one tick or candle.
type Result struct {
	Fired   bool               // condition became true: emit exactly one alert
	Changed bool               // Active flipped (fire or re-arm): must be persisted
	Values  map[string]float64 // operand values at this moment
}

// Evaluate runs the condition against env and advances state. Every comparison
// is evaluated (no short-circuit) so that crossing state stays exact for all branches.
func (c *Condition) Evaluate(env Env, st *State) Result {
	if st.Prev == nil {
		st.Prev = make(map[int]*Pair, c.comparisons)
	}
	values := make(map[string]float64, c.comparisons*2)
	now := c.eval(c.Root, env, st, values)
	res := Result{Values: values}
	if now && !st.Active {
		res.Fired = true
		st.Gen++
	}
	res.Changed = now != st.Active
	st.Active = now
	return res
}

func (c *Condition) eval(n *Node, env Env, st *State, values map[string]float64) bool {
	switch {
	case n.News != nil:
		return false // news rules are driven by the news worker, not by prices
	case n.All != nil:
		ok := true
		for _, ch := range n.All {
			if !c.eval(ch, env, st, values) {
				ok = false
			}
		}
		return ok
	case n.Any != nil:
		ok := false
		for _, ch := range n.Any {
			if c.eval(ch, env, st, values) {
				ok = true
			}
		}
		return ok
	}
	l, lok := n.Left.Resolve(env)
	r, rok := n.Right.Resolve(env)
	for _, side := range []struct {
		o  Operand
		v  float64
		ok bool
	}{{n.Left, l, lok}, {n.Right, r, rok}} {
		if _, constant := side.o.(valueOperand); side.ok && !constant {
			values[side.o.Label()] = side.v
		}
	}
	if !lok || !rok {
		delete(st.Prev, n.id) // an unknown observation breaks crossing continuity
		return false
	}
	cur := Pair{L: l, R: r}
	res := operators[n.Op](st.Prev[n.id], cur)
	st.Prev[n.id] = &cur
	return res
}

func sortedKeys(m map[string]bool) string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return strings.Join(ks, ", ")
}
