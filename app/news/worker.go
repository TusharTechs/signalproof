// Package news turns a symbol's news feed into alerts (level 8).
//
// A news rule is {"news": {}} or {"news": {"contains": "dividend"}}. It fires once
// for every news item about the symbol that is published after the rule was
// created. The feed of a symbol is fetched once per poll and shared by every rule
// on that symbol, so credits grow with distinct symbols, not with rules.
package news

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"signalproof/app/alert"
	"signalproof/app/condition"
	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/rule"
)

// Source fetches the latest news of a symbol.
type Source interface {
	News(ctx context.Context, symbol string, size int) ([]market.NewsItem, error)
}

const (
	feedSize = 10  // items fetched per poll (the API accepts at most 10)
	seenCap  = 200 // item ids remembered per rule and symbol
	// creditsPerMinute caps what news polling may spend, so price and fundamentals
	// data always keep most of the budget.
	creditsPerMinute = 60
)

// Worker polls news for the symbols of news rules and records alerts.
type Worker struct {
	src     Source
	journal *journal.Journal
	log     *slog.Logger
	every   time.Duration
	now     func() time.Time

	mu     sync.Mutex
	rules  map[string]rule.Rule
	states map[journal.Key]*condition.State
	kick   chan struct{}

	polls, items, fired, failures int64
	lastRun                       time.Time
}

// NewWorker builds a worker that polls at most every interval.
func NewWorker(src Source, j *journal.Journal, every time.Duration, log *slog.Logger) *Worker {
	return &Worker{src: src, journal: j, log: log, every: every, now: time.Now,
		rules: map[string]rule.Rule{}, states: map[journal.Key]*condition.State{}, kick: make(chan struct{}, 1)}
}

// RuleAdded starts watching the news of a rule's symbols.
func (w *Worker) RuleAdded(r rule.Rule) {
	if r.Mode != condition.ModeNews {
		return
	}
	w.mu.Lock()
	w.rules[r.ID] = r
	w.mu.Unlock()
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// RuleRemoved stops watching a rule.
func (w *Worker) RuleRemoved(r rule.Rule) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.rules, r.ID)
	for _, s := range r.Symbols {
		delete(w.states, journal.Key{Rule: r.ID, Symbol: s})
	}
}

// Run loads persisted state and polls until ctx ends.
func (w *Worker) Run(ctx context.Context) {
	states, err := w.journal.States(ctx)
	if err != nil {
		w.log.Error("news worker: load state", "err", err)
		return
	}
	w.mu.Lock()
	for k, st := range states {
		st := st
		w.states[k] = &st
	}
	w.mu.Unlock()
	for {
		n := w.Poll(ctx)
		wait := w.every
		// one credit per symbol: stretch the interval so polling stays under budget
		if need := time.Duration((n+creditsPerMinute-1)/creditsPerMinute) * time.Minute; need > wait {
			wait = need
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		case <-w.kick:
			select { // coalesce a burst of new rules into one poll
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
}

// Poll fetches the feed of every watched symbol once and evaluates all news rules.
// It returns the number of symbols polled.
func (w *Worker) Poll(ctx context.Context) int {
	w.mu.Lock()
	bySymbol := map[string][]rule.Rule{}
	for _, r := range w.rules {
		for _, s := range r.Symbols {
			bySymbol[s] = append(bySymbol[s], r)
		}
	}
	w.lastRun = w.now().UTC()
	w.mu.Unlock()

	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for sym, rules := range bySymbol {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(sym string, rules []rule.Rule) {
			defer func() { <-sem; wg.Done() }()
			items, err := w.src.News(ctx, sym, feedSize)
			w.mu.Lock()
			w.polls++
			if err != nil {
				w.failures++
			}
			w.mu.Unlock()
			if err != nil {
				w.log.Warn("news poll failed, will retry", "symbol", sym, "err", err)
				return
			}
			for _, r := range rules {
				if err := w.evaluate(ctx, r, sym, items); err != nil {
					w.log.Warn("news rule check failed, will retry", "rule", r.ID, "symbol", sym, "err", err)
				}
			}
		}(sym, rules)
	}
	wg.Wait()
	return len(bySymbol)
}

// evaluate fires one alert per unseen item published after the rule was created.
// The seen ids and the alerts are committed together, and the alert id is derived
// from the item id, so a crash or a repeated poll cannot alert twice.
func (w *Worker) evaluate(ctx context.Context, r rule.Rule, sym string, items []market.NewsItem) error {
	key := journal.Key{Rule: r.ID, Symbol: sym}
	w.mu.Lock()
	cur, ok := w.states[key]
	if !ok {
		cur = &condition.State{}
		w.states[key] = cur
	}
	st := journal.Clone(cur)
	w.mu.Unlock()

	seen := make(map[string]bool, len(st.Seen))
	for _, id := range st.Seen {
		seen[id] = true
	}
	sorted := append([]market.NewsItem(nil), items...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Time.Before(sorted[j].Time) })

	filter := r.Cond.Root.News
	now := w.now().UTC()
	var alerts []alert.Alert
	changed := false
	for _, it := range sorted {
		if seen[it.ID] {
			continue
		}
		seen[it.ID] = true
		st.Seen = append(st.Seen, it.ID)
		changed = true
		if it.Time.Before(r.CreatedAt) || !filter.Matches(it.Title) {
			continue // published before the rule existed, or filtered out
		}
		st.Gen++
		alerts = append(alerts, alert.Alert{
			AlertID: alert.ID(r.ID, sym+"\x00news\x00"+it.ID, 0), RuleID: r.ID, UserID: r.UserID, Symbol: sym,
			TriggeredAt: it.Time, DetectedAt: now, Values: map[string]float64{},
			Info: map[string]string{"title": it.Title, "source": it.Source, "news_id": it.ID},
		})
	}
	if !changed {
		return nil
	}
	if len(st.Seen) > seenCap {
		st.Seen = append([]string(nil), st.Seen[len(st.Seen)-seenCap:]...)
	}
	if err := w.journal.Commit(ctx, alerts, []journal.Entry{{Key: key, State: st}}, nil); err != nil {
		return err
	}
	w.mu.Lock()
	if _, live := w.rules[r.ID]; live {
		*cur = st
	}
	w.items += int64(len(sorted))
	w.fired += int64(len(alerts))
	w.mu.Unlock()
	return nil
}

// Stats is reported by /status.
type Stats struct {
	Rules    int       `json:"news_rules"`
	Polls    int64     `json:"polls"`
	Fired    int64     `json:"alerts_fired"`
	Failures int64     `json:"failures"`
	LastRun  time.Time `json:"last_run"`
}

// Stats returns counters.
func (w *Worker) Stats() Stats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return Stats{Rules: len(w.rules), Polls: w.polls, Fired: w.fired, Failures: w.failures, LastRun: w.lastRun}
}
