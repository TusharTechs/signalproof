// Package stream is the real-time engine: ticks from the WebSocket and from
// POST /eval/ticks go through the same path, per-symbol shards build candles,
// update indicators and evaluate only the rules of the tick's symbol.
package stream

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"signalproof/app/alert"
	"signalproof/app/condition"
	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/rule"
)

// warmupBars is how many candles are requested from /time_series to warm indicators.
const warmupBars = 1000

// Warmer fetches historical candles for indicator warm-up.
type Warmer interface {
	TimeSeries(ctx context.Context, symbol, interval string, size int) ([]market.Candle, market.SeriesMeta, error)
}

// Subscriber manages WebSocket subscriptions.
type Subscriber interface {
	Subscribe(symbols ...string)
	Unsubscribe(symbols ...string)
}

// TickError is a rejected eval tick; the request is not applied.
type TickError struct{ Msg string }

func (e *TickError) Error() string { return e.Msg }

type shard struct {
	in      chan func()
	symbols map[string]*symbol
}

// Engine evaluates stream rules on ticks.
type Engine struct {
	shards []*shard
	repo   *Repository
	warmer Warmer
	subs   Subscriber
	log    *slog.Logger
	ctx    context.Context

	evalMu sync.Mutex // eval requests are all-or-nothing: validate, then apply, one at a time

	statesMu sync.Mutex
	states   map[journal.Key]condition.State // persisted state, consumed when rules attach

	warmMu  sync.Mutex
	warming map[string]bool

	liveTicks, evalTicks, alerts, pairs, corrections atomic.Int64
	lat                                              latency

	// failStop is called when a commit fails. Rule state in memory is then ahead of
	// the database, so the process exits and restarts from the last commit (systemd
	// brings it back in ~200 ms) instead of running on with state that is not on disk.
	failStop func(error)
}

// New builds an engine; call Start before use.
func New(repo *Repository, warmer Warmer, subs Subscriber, log *slog.Logger) *Engine {
	n := runtime.NumCPU()
	e := &Engine{repo: repo, warmer: warmer, subs: subs, log: log, warming: map[string]bool{}}
	e.failStop = func(err error) {
		log.Error("commit failed, exiting to restart from the last commit", "err", err)
		os.Exit(1)
	}
	for range n {
		e.shards = append(e.shards, &shard{in: make(chan func(), 4096), symbols: map[string]*symbol{}})
	}
	return e
}

// Start restores persisted state and runs the shards until ctx ends.
func (e *Engine) Start(ctx context.Context) error {
	e.ctx = ctx
	states, err := e.repo.journal.States(ctx)
	if err != nil {
		return fmt.Errorf("load rule state: %w", err)
	}
	e.states = states
	syms, err := e.repo.Symbols(ctx)
	if err != nil {
		return fmt.Errorf("load symbol state: %w", err)
	}
	for name, b := range syms {
		s, err := restoreSymbol(name, b)
		if err != nil {
			e.log.Warn("skip unreadable symbol state", "symbol", name, "err", err)
			continue
		}
		e.shardFor(name).symbols[name] = s
	}
	for _, sh := range e.shards {
		go func(sh *shard) {
			for {
				select {
				case <-ctx.Done():
					return
				case f := <-sh.in:
					f()
				}
			}
		}(sh)
	}
	e.log.Info("stream engine started", "shards", len(e.shards), "restored_states", len(states), "restored_symbols", len(syms))
	return nil
}

func (e *Engine) shardFor(sym string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(sym))
	return e.shards[h.Sum32()%uint32(len(e.shards))]
}

// do runs f on the symbol's shard and waits.
func (e *Engine) do(sym string, f func(sh *shard)) {
	sh := e.shardFor(sym)
	done := make(chan struct{})
	sh.in <- func() { f(sh); close(done) }
	<-done
}

func (sh *shard) symbol(name string) *symbol {
	s, ok := sh.symbols[name]
	if !ok {
		s = newSymbol(name)
		sh.symbols[name] = s
	}
	return s
}

// RuleAdded attaches a stream rule to each of its symbols. Daily rules are ignored.
func (e *Engine) RuleAdded(r rule.Rule) {
	if r.Mode != condition.ModeStream {
		return
	}
	for _, sym := range r.Symbols {
		st := e.takeState(r.ID, sym)
		var warm []string
		e.do(sym, func(sh *shard) { warm = sh.symbol(sym).attach(r, st) })
		e.pairs.Add(1)
		for _, iv := range warm {
			e.warm(sym, iv)
		}
		if !IsEval(sym) {
			e.subs.Subscribe(sym)
		}
	}
}

// RuleRemoved detaches a stream rule.
func (e *Engine) RuleRemoved(r rule.Rule) {
	if r.Mode != condition.ModeStream {
		return
	}
	for _, sym := range r.Symbols {
		e.do(sym, func(sh *shard) {
			s, ok := sh.symbols[sym]
			if !ok {
				return
			}
			s.detach(r.ID)
			if len(s.rules) == 0 && !IsEval(sym) {
				delete(sh.symbols, sym)
			}
		})
		e.pairs.Add(-1)
		if !IsEval(sym) {
			e.subs.Unsubscribe(sym)
		}
	}
}

func (e *Engine) takeState(ruleID, sym string) *condition.State {
	e.statesMu.Lock()
	defer e.statesMu.Unlock()
	k := journal.Key{Rule: ruleID, Symbol: sym}
	if st, ok := e.states[k]; ok {
		delete(e.states, k)
		return &st
	}
	return &condition.State{}
}

// warm fetches history for a live symbol's interval once, off the shard goroutine.
func (e *Engine) warm(sym, interval string) {
	key := sym + "|" + interval
	e.warmMu.Lock()
	if e.warming[key] {
		e.warmMu.Unlock()
		return
	}
	e.warming[key] = true
	e.warmMu.Unlock()
	go func() {
		defer func() {
			e.warmMu.Lock()
			delete(e.warming, key)
			e.warmMu.Unlock()
		}()
		// Retry until warmed: under credit pressure (many symbols after a restart)
		// a fetch can wait out its minute or hit 429, and an unwarmed RSI(14) on 1h
		// would otherwise stay unknown for hours.
		var candles []market.Candle
		for attempt, backoff := 1, 5*time.Second; ; attempt++ {
			if !e.needsWarm(sym, interval) {
				return
			}
			ctx, cancel := context.WithTimeout(e.ctx, 2*time.Minute)
			var err error
			candles, _, err = e.warmer.TimeSeries(ctx, sym, interval, warmupBars)
			cancel()
			if err == nil {
				break
			}
			if errors.Is(err, market.ErrNotFound) || e.ctx.Err() != nil {
				e.log.Warn("indicator warm-up failed", "symbol", sym, "interval", interval, "err", err)
				return
			}
			e.log.Warn("indicator warm-up failed, retrying", "symbol", sym, "interval", interval, "attempt", attempt, "in", backoff, "err", err)
			select {
			case <-e.ctx.Done():
				return
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 2*time.Minute)
		}
		e.do(sym, func(sh *shard) {
			if s, ok := sh.symbols[sym]; ok {
				if sr, ok := s.Series[interval]; ok && !sr.Warmed {
					sr.warm(candles)
				}
			}
		})
		e.log.Info("indicators warmed up", "symbol", sym, "interval", interval, "candles", len(candles))
	}()
}

// needsWarm reports whether a live symbol still has an unwarmed series for interval.
func (e *Engine) needsWarm(sym, interval string) bool {
	res := make(chan bool, 1)
	e.do(sym, func(sh *shard) {
		s, ok := sh.symbols[sym]
		if !ok {
			res <- false
			return
		}
		sr, ok := s.Series[interval]
		res <- ok && !sr.Warmed
	})
	select {
	case v := <-res:
		return v
	case <-e.ctx.Done():
		return false
	}
}

// Live handles a WebSocket tick. Blocking when the shard queue is full is the backpressure.
func (e *Engine) Live(t market.Tick) {
	if IsEval(t.Symbol) {
		return // EVAL: symbols only take ticks from /eval/ticks
	}
	received := time.Now()
	sh := e.shardFor(t.Symbol)
	sh.in <- func() {
		s, ok := sh.symbols[t.Symbol]
		if !ok {
			return
		}
		e.liveTicks.Add(1)
		if s.isCorrection(t.Time) {
			// A late price for a closed minute fixes that candle's close (and the
			// indicators on it). It is not the latest price, and an indicator crosses
			// only on the tick that closes its candle, so no rule is checked here.
			if s.correct(t.Time, t.Price) {
				e.corrections.Add(1)
			}
			return
		}
		alerts, states := e.evaluate(s, t, false)
		if len(alerts) > 0 || len(states) > 0 {
			if err := e.repo.Commit(context.WithoutCancel(e.ctx), alerts, states, nil); err != nil {
				e.commitFailed(fmt.Errorf("commit live alerts for %s: %w", t.Symbol, err))
			}
		}
		e.lat.add(time.Since(received))
	}
}

// tickTime is the moment of a price. Twelve Data's WebSocket timestamp is the minute
// the price belongs to (it places the price in a candle), while the moment of the
// price is when the event arrives; the organizers measure latency from there.
// EVAL: ticks carry their own exact timestamp.
func tickTime(sym string, t market.Tick) time.Time {
	if IsEval(sym) || t.Received.IsZero() {
		return t.Time
	}
	return t.Received.UTC()
}

// evaluate applies one tick and checks every rule of the symbol.
func (e *Engine) evaluate(s *symbol, t market.Tick, allStates bool) ([]alert.Alert, []journal.Entry) {
	s.observe(t.Time, t.Price)
	s.hist.add(tickTime(s.Name, t), t.Price)
	now := time.Now().UTC()
	var alerts []alert.Alert
	var states []journal.Entry
	for _, re := range s.rules {
		res := re.rule.Cond.Evaluate(env{s}, re.state)
		if res.Fired {
			alerts = append(alerts, alert.Alert{
				AlertID:     alert.ID(re.rule.ID, s.Name, re.state.Gen),
				RuleID:      re.rule.ID,
				UserID:      re.rule.UserID,
				Symbol:      s.Name,
				TriggeredAt: tickTime(s.Name, t),
				ReceivedAt:  t.Received,
				DetectedAt:  now,
				Values:      res.Values,
			})
		}
		if res.Changed || allStates {
			states = append(states, journal.Entry{Key: journal.Key{Rule: re.rule.ID, Symbol: s.Name}, State: journal.Clone(re.state)})
		}
	}
	e.alerts.Add(int64(len(alerts)))
	return alerts, states
}

// Eval applies a batch of eval ticks: all or nothing. It returns after every tick
// was checked against rules and its alerts are committed.
func (e *Engine) Eval(ctx context.Context, ticks []market.Tick) error {
	e.evalMu.Lock()
	defer e.evalMu.Unlock()

	last := map[string]time.Time{}
	for i, t := range ticks {
		if !IsEval(t.Symbol) {
			return &TickError{fmt.Sprintf("ticks[%d]: symbol %q must start with %q: eval ticks only drive EVAL: symbols", i, t.Symbol, EvalPrefix)}
		}
		prev, seen := last[t.Symbol]
		if !seen {
			prev = e.lastTS(t.Symbol)
		}
		if t.Time.Before(prev) {
			return &TickError{fmt.Sprintf("ticks[%d]: %s timestamp %s is before the previous tick %s",
				i, t.Symbol, t.Time.UTC().Format(alert.TimeLayout), prev.UTC().Format(alert.TimeLayout))}
		}
		last[t.Symbol] = t.Time
	}

	byShard := map[*shard][]market.Tick{}
	for _, t := range ticks {
		sh := e.shardFor(t.Symbol)
		byShard[sh] = append(byShard[sh], t)
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(byShard))
	for sh, ts := range byShard {
		wg.Add(1)
		sh.in <- func() {
			defer wg.Done()
			errs <- e.applyEval(ctx, sh, ts)
		}
	}
	wg.Wait()
	close(errs)
	var all []error
	for err := range errs {
		if err != nil {
			all = append(all, err)
		}
	}
	return errors.Join(all...)
}

func (e *Engine) applyEval(ctx context.Context, sh *shard, ticks []market.Tick) error {
	start := time.Now()
	var alerts []alert.Alert
	states := map[journal.Key]journal.Entry{}
	touched := map[string]*symbol{}
	for _, t := range ticks {
		s := sh.symbol(t.Symbol)
		touched[t.Symbol] = s
		a, st := e.evaluate(s, t, true)
		alerts = append(alerts, a...)
		for _, row := range st {
			states[row.Key] = row
		}
	}
	rows := make([]journal.Entry, 0, len(states))
	for _, r := range states {
		rows = append(rows, r)
	}
	syms := make([]symbolRow, 0, len(touched))
	for name, s := range touched {
		b, err := s.snapshot()
		if err != nil {
			return err
		}
		syms = append(syms, symbolRow{symbol: name, state: b})
	}
	sort.Slice(alerts, func(i, j int) bool { return alerts[i].TriggeredAt.Before(alerts[j].TriggeredAt) })
	// Ticks are already applied in memory: finish the write even if the client leaves.
	if err := e.repo.Commit(context.WithoutCancel(ctx), alerts, rows, syms); err != nil {
		err = fmt.Errorf("commit eval ticks: %w", err)
		e.commitFailed(err)
		return err
	}
	e.evalTicks.Add(int64(len(ticks)))
	e.lat.add(time.Since(start) / time.Duration(max(len(ticks), 1)))
	return nil
}

func (e *Engine) commitFailed(err error) {
	if e.ctx.Err() != nil {
		e.log.Warn("commit during shutdown failed", "err", err)
		return
	}
	e.failStop(err)
}

func (e *Engine) lastTS(sym string) time.Time {
	var t time.Time
	e.do(sym, func(sh *shard) {
		if s, ok := sh.symbols[sym]; ok {
			t = s.LastTS
		}
	})
	return t
}

// SymbolQuote is the latest price of a symbol with active rules.
type SymbolQuote struct {
	Symbol string    `json:"symbol"`
	Price  float64   `json:"price"`
	Time   time.Time `json:"time"`
	Rules  int       `json:"rules"`
}

// Quotes returns the latest price of every symbol the engine tracks.
func (e *Engine) Quotes() []SymbolQuote {
	var mu sync.Mutex
	var out []SymbolQuote
	var wg sync.WaitGroup
	for _, sh := range e.shards {
		wg.Add(1)
		sh.in <- func() {
			defer wg.Done()
			mu.Lock()
			defer mu.Unlock()
			for _, s := range sh.symbols {
				if s.HasPrice || len(s.rules) > 0 {
					out = append(out, SymbolQuote{Symbol: s.Name, Price: s.Price, Time: s.LastTS, Rules: len(s.rules)})
				}
			}
		}
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return out
}

// History returns a symbol's recent prices (at most one per second, oldest first).
func (e *Engine) History(sym string) ([]PricePoint, bool) {
	var pts []PricePoint
	found := false
	e.do(sym, func(sh *shard) {
		if s, ok := sh.symbols[sym]; ok {
			pts, found = s.hist.points(), true
		}
	})
	return pts, found
}

// Stats is reported by /status.
type Stats struct {
	Shards     int     `json:"shards"`
	RulePairs  int64   `json:"rule_symbol_pairs"`
	LiveTicks  int64   `json:"live_ticks"`
	EvalTicks  int64   `json:"eval_ticks"`
	Corrected  int64   `json:"candles_corrected"` // closed candles fixed by late prices
	Alerts     int64   `json:"alerts_fired"`
	QueueDepth int     `json:"queue_depth"`
	P50Ms      float64 `json:"tick_latency_p50_ms"`
	P99Ms      float64 `json:"tick_latency_p99_ms"`
}

// Stats returns engine counters.
func (e *Engine) Stats() Stats {
	q := 0
	for _, sh := range e.shards {
		q += len(sh.in)
	}
	p50, p99 := e.lat.percentiles()
	return Stats{Shards: len(e.shards), RulePairs: e.pairs.Load(), LiveTicks: e.liveTicks.Load(), EvalTicks: e.evalTicks.Load(),
		Corrected: e.corrections.Load(), Alerts: e.alerts.Load(), QueueDepth: q, P50Ms: p50, P99Ms: p99}
}

// latency keeps the last samples of tick processing time.
type latency struct {
	mu   sync.Mutex
	buf  [4096]time.Duration
	n    int
	full bool
}

func (l *latency) add(d time.Duration) {
	l.mu.Lock()
	l.buf[l.n] = d
	l.n++
	if l.n == len(l.buf) {
		l.n, l.full = 0, true
	}
	l.mu.Unlock()
}

func (l *latency) percentiles() (p50, p99 float64) {
	l.mu.Lock()
	n := l.n
	if l.full {
		n = len(l.buf)
	}
	s := make([]time.Duration, n)
	copy(s, l.buf[:n])
	l.mu.Unlock()
	if n == 0 {
		return 0, 0
	}
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	return ms(s[n/2]), ms(s[n*99/100])
}
