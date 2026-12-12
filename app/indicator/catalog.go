package indicator

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// catalog.json is Twelve Data's indicator catalogue (GET /technical_indicators, enabled
// indicators only): the outputs and parameters of every indicator a daily rule can use.
// Rules are checked against it when they are created, so a typo is a 400 that names the fix
// instead of a rule that never fires or a backtest that fails at the API.
//
//go:embed catalog.json
var catalogJSON []byte

type catalogEntry struct {
	Outputs []string `json:"outputs"`
	Params  []string `json:"params"`
}

var catalog = func() map[string]catalogEntry {
	var c map[string]catalogEntry
	if err := json.Unmarshal(catalogJSON, &c); err != nil {
		panic("indicator: bad catalog.json: " + err.Error())
	}
	return c
}()

// ValidateDaily checks a 1day spec against the API's catalogue: the name, the output and
// every parameter must exist.
func ValidateDaily(s Spec) error {
	e, ok := catalog[s.Name]
	if !ok {
		msg := fmt.Sprintf("indicator %q is not a Twelve Data indicator", s.Name)
		if near := nearest(s.Name); near != "" {
			msg += fmt.Sprintf(", did you mean %q?", near)
		}
		return fmt.Errorf("%s (all %d: https://twelvedata.com/docs#technical-indicators)", msg, len(catalog))
	}
	if s.Output != "" && !slices.Contains(e.Outputs, s.Output) {
		return fmt.Errorf("indicator %s: unknown output %q, one of: %s", s.Name, s.Output, strings.Join(e.Outputs, ", "))
	}
	for k := range s.Params {
		if !slices.Contains(e.Params, k) {
			if len(e.Params) == 0 {
				return fmt.Errorf("indicator %s: takes no parameters, got %q", s.Name, k)
			}
			return fmt.Errorf("indicator %s: unknown parameter %q, supported: %s", s.Name, k, strings.Join(e.Params, ", "))
		}
	}
	return nil
}

// nearest returns the catalogue name closest to name, if it is a likely typo.
func nearest(name string) string {
	best, bestD := "", 3
	for k := range catalog {
		if d := editDistance(name, k); d < bestD || (d == bestD && best != "" && k < best) {
			best, bestD = k, d
		}
	}
	if bestD > 2 {
		return ""
	}
	return best
}

func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur := make([]int, len(b)+1)
		cur[0] = i
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev = cur
	}
	return prev[len(b)]
}
