package condition

import (
	"sort"
	"strings"
)

// Pair is the value of both sides of a comparison at one tick or candle.
type Pair struct {
	L float64 `json:"l"`
	R float64 `json:"r"`
}

// Operator decides a comparison. prev is nil when the previous tick or candle
// had no known value for either side: a crossing needs a real previous observation.
type Operator func(prev *Pair, cur Pair) bool

// operators is the single place where operators are registered.
var operators = map[string]Operator{
	"gt":            func(_ *Pair, c Pair) bool { return c.L > c.R },
	"gte":           func(_ *Pair, c Pair) bool { return c.L >= c.R },
	"lt":            func(_ *Pair, c Pair) bool { return c.L < c.R },
	"lte":           func(_ *Pair, c Pair) bool { return c.L <= c.R },
	"crosses_above": func(p *Pair, c Pair) bool { return p != nil && p.L <= p.R && c.L > c.R },
	"crosses_below": func(p *Pair, c Pair) bool { return p != nil && p.L >= p.R && c.L < c.R },
}

func operatorNames() string {
	names := make([]string, 0, len(operators))
	for k := range operators {
		names = append(names, k)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}
