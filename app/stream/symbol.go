package stream

import (
	"encoding/json"
	"strings"
	"time"

	"signalproof/app/condition"
	"signalproof/app/indicator"
	"signalproof/app/rule"
)

// EvalPrefix marks symbols that only receive ticks from POST /eval/ticks.
const EvalPrefix = "EVAL:"

// IsEval reports an eval-only symbol.
func IsEval(symbol string) bool { return strings.HasPrefix(symbol, EvalPrefix) }

type ruleEntry struct {
	rule  rule.Rule
	state *condition.State
}

// symbol is owned by exactly one shard goroutine: no locks, strict tick order.
type symbol struct {
	Name     string             `json:"symbol"`
	LastTS   time.Time          `json:"last_ts"`
	Price    float64            `json:"price"`
	HasPrice bool               `json:"has_price"`
	Series   map[string]*series `json:"series"`

	rules map[string]*ruleEntry
	hist  history // recent prices for charts; not persisted
}

// history keeps recent prices, at most one per second, in a fixed-size ring.
type history struct {
	pts  [historySize]PricePoint
	n    int
	full bool
}

const historySize = 600

// PricePoint is one sampled price: unix milliseconds and price.
type PricePoint [2]float64

func (h *history) add(t time.Time, price float64) {
	ms := float64(t.UnixMilli())
	if last := h.last(); last != nil && ms-last[0] < 1000 {
		last[1] = price // same second: keep the latest price
		return
	}
	h.pts[h.n] = PricePoint{ms, price}
	h.n = (h.n + 1) % historySize
	if h.n == 0 {
		h.full = true
	}
}

func (h *history) last() *PricePoint {
	if !h.full && h.n == 0 {
		return nil
	}
	return &h.pts[(h.n+historySize-1)%historySize]
}

func (h *history) points() []PricePoint {
	if !h.full {
		return append([]PricePoint(nil), h.pts[:h.n]...)
	}
	return append(append([]PricePoint(nil), h.pts[h.n:]...), h.pts[:h.n]...)
}

func newSymbol(name string) *symbol {
	s := &symbol{Name: name, Series: map[string]*series{}, rules: map[string]*ruleEntry{}}
	if IsEval(name) {
		// EVAL: symbols have no warm-up, so candles of every interval are built from
		// the first tick on: a rule created later still sees the full history.
		for iv := range indicator.StreamIntervals {
			s.Series[iv] = newSeries(iv)
		}
	}
	return s
}

func restoreSymbol(name string, b []byte) (*symbol, error) {
	s := newSymbol(name)
	if err := json.Unmarshal(b, s); err != nil {
		return nil, err
	}
	for _, sr := range s.Series {
		sr.init()
	}
	return s, nil
}

func (s *symbol) snapshot() ([]byte, error) { return json.Marshal(s) }

// observe applies a tick to price and candles.
func (s *symbol) observe(t time.Time, price float64) {
	for _, sr := range s.Series {
		sr.tick(t, price)
	}
	s.Price, s.HasPrice = price, true
	if t.After(s.LastTS) {
		s.LastTS = t
	}
}

// isCorrection reports a live price for a minute older than the latest one seen:
// Twelve Data's correction of a closed minute, not a new price.
func (s *symbol) isCorrection(t time.Time) bool {
	return !s.LastTS.IsZero() && t.UTC().Truncate(time.Minute).Before(s.LastTS.UTC().Truncate(time.Minute))
}

// correct applies a correction to the closed candles of every series.
func (s *symbol) correct(t time.Time, price float64) (changed bool) {
	for _, sr := range s.Series {
		if sr.correct(t, price) {
			changed = true
		}
	}
	return changed
}

// env exposes a symbol to the condition evaluator.
type env struct{ s *symbol }

func (e env) Price() (float64, bool) { return e.s.Price, e.s.HasPrice }

func (e env) Indicator(spec indicator.Spec) (float64, bool) {
	sr, ok := e.s.Series[spec.Interval]
	if !ok {
		return 0, false
	}
	ind, ok := sr.inds[spec.SeriesKey()]
	if !ok {
		return 0, false
	}
	return ind.Value(spec.Output)
}

// Field is never used by stream rules: a field makes a rule daily.
func (e env) Field(string) (float64, bool) { return 0, false }

// attach adds a rule; it returns the intervals that need warm-up from the API.
func (s *symbol) attach(r rule.Rule, st *condition.State) (needWarm []string) {
	s.rules[r.ID] = &ruleEntry{rule: r, state: st}
	for _, spec := range r.Cond.Indicators() {
		sr, ok := s.Series[spec.Interval]
		if !ok {
			sr = newSeries(spec.Interval)
			s.Series[spec.Interval] = sr
		}
		_ = sr.addIndicator(spec) // validated when the rule was created
		if !IsEval(s.Name) && !sr.Warmed {
			needWarm = append(needWarm, spec.Interval)
		}
	}
	// "Crosses" compares with the symbol's previous tick, even if that tick came
	// before the rule existed: seed the comparisons of a fresh rule from the current
	// values, without firing.
	if s.HasPrice && !st.Active && st.Gen == 0 && len(st.Prev) == 0 {
		var seed condition.State
		r.Cond.Evaluate(env{s}, &seed)
		st.Prev = seed.Prev
	}
	return needWarm
}

func (s *symbol) detach(ruleID string) {
	e, ok := s.rules[ruleID]
	if !ok {
		return
	}
	delete(s.rules, ruleID)
	for _, spec := range e.rule.Cond.Indicators() {
		if sr, ok := s.Series[spec.Interval]; ok {
			sr.removeIndicator(spec)
			if len(sr.refs) == 0 && !IsEval(s.Name) {
				delete(s.Series, spec.Interval)
			}
		}
	}
}
