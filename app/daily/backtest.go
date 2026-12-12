package daily

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"signalproof/app/condition"
	"signalproof/app/indicator"
	"signalproof/app/market"
	"signalproof/app/rule"
)

// MaxDays bounds a backtest window.
const MaxDays = 365

// BacktestAlert is one firing found by a backtest.
type BacktestAlert struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"` // the candle's date
	Values      map[string]float64 `json:"values"`
}

// BacktestResult is the response of a backtest.
type BacktestResult struct {
	Alerts   []BacktestAlert   `json:"alerts"`
	Days     int               `json:"days"`
	Windows  map[string]Window `json:"windows"`
	Warnings []string          `json:"warnings,omitempty"`
}

// Window is the date range evaluated for a symbol.
type Window struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// UnsupportedError means the rule cannot be backtested on daily data.
type UnsupportedError struct{ Msg string }

func (e *UnsupportedError) Error() string { return e.Msg }

// Backtester replays rules over daily candles.
type Backtester struct {
	data   *Data
	budget *market.Budget // credits of backtests, apart from live rules
}

// NewBacktester builds a backtester that charges its API calls to budget (may be nil).
func NewBacktester(data *Data, budget *market.Budget) *Backtester {
	return &Backtester{data: data, budget: budget}
}

// Run evaluates r over the last days closed candles of each symbol, with the same
// evaluator and firing semantics as live: fire when the condition becomes true.
func (b *Backtester) Run(ctx context.Context, r rule.Rule, days int) (BacktestResult, error) {
	ctx = market.WithBudget(ctx, b.budget)
	if days < 1 || days > MaxDays {
		return BacktestResult{}, &UnsupportedError{fmt.Sprintf("days must be from 1 to %d", MaxDays)}
	}
	if r.Mode == condition.ModeNews {
		return BacktestResult{}, &UnsupportedError{"news rules fire on news published after the rule is created; there is no price history to backtest"}
	}
	for _, spec := range r.Cond.Indicators() {
		if spec.Interval != indicator.DailyInterval {
			return BacktestResult{}, &UnsupportedError{fmt.Sprintf("backtest runs on daily candles, but the rule uses %s on %s: use interval 1day", spec.Name, spec.Interval)}
		}
	}
	res := BacktestResult{Alerts: []BacktestAlert{}, Days: days, Windows: map[string]Window{}}
	var mu sync.Mutex
	var firstErr error
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for _, sym := range r.Symbols {
		wg.Add(1)
		sem <- struct{}{}
		go func(sym string) {
			defer func() { <-sem; wg.Done() }()
			alerts, win, warn, err := b.symbol(ctx, r.Cond, sym, days)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil && firstErr == nil:
				firstErr = fmt.Errorf("%s: %w", sym, err)
			case warn != "":
				res.Warnings = append(res.Warnings, warn)
			}
			if win.From != "" {
				res.Windows[sym] = win
			}
			res.Alerts = append(res.Alerts, alerts...)
		}(sym)
	}
	wg.Wait()
	if firstErr != nil {
		return BacktestResult{}, firstErr
	}
	sort.Slice(res.Alerts, func(i, j int) bool {
		if res.Alerts[i].TriggeredAt != res.Alerts[j].TriggeredAt {
			return res.Alerts[i].TriggeredAt < res.Alerts[j].TriggeredAt
		}
		return res.Alerts[i].Symbol < res.Alerts[j].Symbol
	})
	sort.Strings(res.Warnings)
	return res, nil
}

func (b *Backtester) symbol(ctx context.Context, c *condition.Condition, sym string, days int) ([]BacktestAlert, Window, string, error) {
	candles, err := b.data.Candles(ctx, sym)
	if err != nil {
		return nil, Window{}, "", err
	}
	if len(candles) == 0 {
		return nil, Window{}, fmt.Sprintf("%s: no daily candles from the API", sym), nil
	}
	env := &dayEnv{ctx: ctx, data: b.data, symbol: sym, inds: map[string]map[string]float64{}, fields: map[string]fieldVal{}}
	if err := env.load(c); err != nil {
		return nil, Window{}, "", err
	}
	start := max(len(candles)-days, 0)
	st := &condition.State{}
	if start > 0 {
		// The day before the window sets the starting state for crossings only.
		env.day = candles[start-1]
		c.Evaluate(env, st)
		st.Active = false
	}
	var out []BacktestAlert
	for _, cd := range candles[start:] {
		env.day = cd
		if r := c.Evaluate(env, st); r.Fired {
			out = append(out, BacktestAlert{Symbol: sym, TriggeredAt: cd.Date, Values: r.Values})
		}
	}
	return out, Window{From: candles[start].Date, To: candles[len(candles)-1].Date}, "", nil
}

type fieldVal struct {
	v  float64
	ok bool
}

// dayEnv evaluates operands on one daily candle.
type dayEnv struct {
	ctx    context.Context
	data   *Data
	symbol string
	day    market.Candle
	inds   map[string]map[string]float64 // spec key -> date -> value
	fields map[string]fieldVal
}

// load fetches every series and field the condition needs, before evaluation.
func (e *dayEnv) load(c *condition.Condition) error {
	for _, spec := range c.Indicators() {
		vals, err := e.data.Indicator(e.ctx, e.symbol, spec)
		if err != nil {
			return err
		}
		e.inds[spec.Key()] = vals
	}
	for _, p := range c.Fields() {
		v, ok, err := e.data.Field(e.ctx, e.symbol, p)
		if err != nil {
			return err
		}
		e.fields[p] = fieldVal{v, ok}
	}
	return nil
}

func (e *dayEnv) Price() (float64, bool) { return e.day.Close, true }

func (e *dayEnv) Indicator(spec indicator.Spec) (float64, bool) {
	v, ok := e.inds[spec.Key()][e.day.Date]
	return v, ok
}

func (e *dayEnv) Field(path string) (float64, bool) {
	f := e.fields[path]
	return f.v, f.ok
}
