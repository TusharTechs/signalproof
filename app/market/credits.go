package market

import (
	"context"
	"sync"
	"time"
)

// CreditLimiter enforces the per-minute credit budget of the API key. Twelve Data
// resets credits at the start of each clock minute, so the window is the clock minute.
type CreditLimiter struct {
	mu     sync.Mutex
	limit  int
	window time.Duration // a clock minute; shorter in tests
	minute int64
	used   int
	total  int64
	now    func() time.Time

	budgets []*Budget // caps for parts of the engine, inside limit
}

// Budget caps what one part of the engine (stream warm-ups, daily rules, news,
// backtests) may spend per minute, inside the key's total. Caps may add up to more
// than the total; what they guarantee is that no single part can take all of it, so
// a large backtest never starves live indicator warm-ups, and the other way round.
type Budget struct {
	Name string
	own  *CreditLimiter
}

type budgetKey struct{}

// WithBudget charges every API call made with ctx to b as well as to the key total.
func WithBudget(ctx context.Context, b *Budget) context.Context {
	if b == nil {
		return ctx
	}
	return context.WithValue(ctx, budgetKey{}, b)
}

// Budget adds a per-minute cap for one part of the engine.
func (l *CreditLimiter) Budget(name string, limit int) *Budget {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := &Budget{Name: name, own: &CreditLimiter{limit: min(limit, l.limit), window: l.window, now: l.now}}
	l.budgets = append(l.budgets, b)
	return b
}

// BudgetStats is one budget's usage, reported by /status.
type BudgetStats struct {
	Name     string `json:"name"`
	Used     int    `json:"used_this_minute"`
	Limit    int    `json:"limit_per_minute"`
	UsedEver int64  `json:"used_total"`
}

// Budgets reports every budget's usage.
func (l *CreditLimiter) Budgets() []BudgetStats {
	l.mu.Lock()
	bs := append([]*Budget(nil), l.budgets...)
	l.mu.Unlock()
	out := make([]BudgetStats, 0, len(bs))
	for _, b := range bs {
		used, total, limit := b.own.Stats()
		out = append(out, BudgetStats{Name: b.Name, Used: used, Limit: limit, UsedEver: total})
	}
	return out
}

// NewCreditLimiter allows limit credits per clock minute.
func NewCreditLimiter(limit int) *CreditLimiter {
	return &CreditLimiter{limit: limit, window: time.Minute, now: time.Now}
}

// Acquire takes one credit, waiting for the next minute when the budget is spent.
// A call made with WithBudget first takes a credit from that budget.
func (l *CreditLimiter) Acquire(ctx context.Context) error {
	if b, ok := ctx.Value(budgetKey{}).(*Budget); ok {
		if err := b.own.wait(ctx); err != nil {
			return err
		}
	}
	return l.wait(ctx)
}

func (l *CreditLimiter) wait(ctx context.Context) error {
	for {
		wait := l.try()
		if wait == 0 {
			return nil
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

func (l *CreditLimiter) try() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	m := l.slot(now)
	if m != l.minute {
		l.minute, l.used = m, 0
	}
	if l.used < l.limit {
		l.used++
		l.total++
		return 0
	}
	return l.untilNext(now)
}

func (l *CreditLimiter) slot(t time.Time) int64 { return t.UnixNano() / int64(l.window) }

// Exhaust marks the current minute as spent, after the API answered 429.
func (l *CreditLimiter) Exhaust() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.minute, l.used = l.slot(l.now()), l.limit
}

// Stats returns credits used in the current minute and in total.
func (l *CreditLimiter) Stats() (minute int, total int64, limit int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.slot(l.now()) != l.minute {
		return 0, l.total, l.limit
	}
	return l.used, l.total, l.limit
}

func (l *CreditLimiter) untilNext(now time.Time) time.Duration {
	return now.Truncate(l.window).Add(l.window).Sub(now) + l.window/1200 // +50 ms per minute against clock skew
}
