package daily

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"signalproof/app/alert"
	"signalproof/app/condition"
	"signalproof/app/journal"
	"signalproof/app/rule"
)

// Worker evaluates daily rules as new daily candles close and records live alerts.
// Many rules on one symbol share one cached series, so credits grow with the number
// of distinct symbols and indicators, not with the number of rules or users.
type Worker struct {
	data    *Data
	journal *journal.Journal
	log     *slog.Logger
	every   time.Duration

	mu     sync.Mutex
	rules  map[string]rule.Rule
	states map[journal.Key]*condition.State
	kick   chan struct{}

	runs, evaluated, fired, failures int64
	lastRun                          time.Time
}

// NewWorker builds a worker that re-checks every interval.
func NewWorker(data *Data, j *journal.Journal, every time.Duration, log *slog.Logger) *Worker {
	return &Worker{data: data, journal: j, log: log, every: every, rules: map[string]rule.Rule{},
		states: map[journal.Key]*condition.State{}, kick: make(chan struct{}, 1)}
}

// RuleAdded starts tracking a daily rule and checks it right away.
func (w *Worker) RuleAdded(r rule.Rule) {
	if r.Mode != condition.ModeDaily {
		return
	}
	w.mu.Lock()
	w.rules[r.ID] = r
	w.mu.Unlock()
	w.Kick()
}

// RuleRemoved stops tracking a rule.
func (w *Worker) RuleRemoved(r rule.Rule) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.rules, r.ID)
	for _, s := range r.Symbols {
		delete(w.states, journal.Key{Rule: r.ID, Symbol: s})
	}
}

// Kick requests an evaluation pass soon.
func (w *Worker) Kick() {
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// Run loads persisted state and evaluates until ctx ends.
func (w *Worker) Run(ctx context.Context) {
	states, err := w.journal.States(ctx)
	if err != nil {
		w.log.Error("daily worker: load state", "err", err)
		return
	}
	w.mu.Lock()
	for k, st := range states {
		st := st
		w.states[k] = &st
	}
	w.mu.Unlock()
	t := time.NewTicker(w.every)
	defer t.Stop()
	for {
		w.pass(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-w.kick:
			// coalesce a burst of new rules into one pass
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
}

type job struct {
	r   rule.Rule
	sym string
	st  *condition.State
}

func (w *Worker) pass(ctx context.Context) {
	w.mu.Lock()
	var jobs []job
	for _, r := range w.rules {
		for _, sym := range r.Symbols {
			k := journal.Key{Rule: r.ID, Symbol: sym}
			st, ok := w.states[k]
			if !ok {
				st = &condition.State{}
				w.states[k] = st
			}
			jobs = append(jobs, job{r, sym, st})
		}
	}
	w.runs++
	w.lastRun = time.Now()
	w.mu.Unlock()

	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for _, j := range jobs {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(j job) {
			defer func() { <-sem; wg.Done() }()
			if err := w.evaluate(ctx, j); err != nil {
				w.mu.Lock()
				w.failures++
				w.mu.Unlock()
				w.log.Warn("daily rule check failed, will retry", "rule", j.r.ID, "symbol", j.sym, "err", err)
			}
		}(j)
	}
	wg.Wait()
}

// evaluate checks every closed candle the rule has not seen yet. A new rule starts
// at the latest closed candle, with the candle before it as crossing context.
func (w *Worker) evaluate(ctx context.Context, j job) error {
	candles, err := w.data.Candles(ctx, j.sym)
	if err != nil || len(candles) == 0 {
		return err
	}
	env := &dayEnv{ctx: ctx, data: w.data, symbol: j.sym, inds: map[string]map[string]float64{}, fields: map[string]fieldVal{}}
	if err := env.load(j.r.Cond); err != nil {
		return err
	}
	st := journal.Clone(j.st) // evaluate on a copy; publish it only after the commit
	start := 0
	if st.Cursor == "" {
		start = len(candles) - 1
		if start > 0 {
			env.day = candles[start-1]
			j.r.Cond.Evaluate(env, &st)
			st.Active = false
		}
	} else {
		for start < len(candles) && candles[start].Date <= st.Cursor {
			start++
		}
	}
	if start >= len(candles) {
		return nil
	}
	var alerts []alert.Alert
	now := time.Now().UTC()
	for _, cd := range candles[start:] {
		env.day = cd
		res := j.r.Cond.Evaluate(env, &st)
		st.Cursor = cd.Date
		if res.Fired {
			alerts = append(alerts, alert.Alert{
				AlertID: alert.ID(j.r.ID, j.sym, st.Gen), RuleID: j.r.ID, UserID: j.r.UserID, Symbol: j.sym,
				TriggeredAt: cd.Time.UTC(), DetectedAt: now, Values: res.Values,
			})
		}
	}
	entry := journal.Entry{Key: journal.Key{Rule: j.r.ID, Symbol: j.sym}, State: st}
	if err := w.journal.Commit(ctx, alerts, []journal.Entry{entry}, nil); err != nil {
		return err
	}
	w.mu.Lock()
	*j.st = st
	w.evaluated += int64(len(candles) - start)
	w.fired += int64(len(alerts))
	w.mu.Unlock()
	return nil
}

// WorkerStats is reported by /status.
type WorkerStats struct {
	Rules     int       `json:"daily_rules"`
	Runs      int64     `json:"runs"`
	Evaluated int64     `json:"candles_evaluated"`
	Fired     int64     `json:"alerts_fired"`
	Failures  int64     `json:"failures"`
	LastRun   time.Time `json:"last_run"`
}

// Stats returns counters.
func (w *Worker) Stats() WorkerStats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return WorkerStats{Rules: len(w.rules), Runs: w.runs, Evaluated: w.evaluated, Fired: w.fired, Failures: w.failures, LastRun: w.lastRun}
}
