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
}

// NewCreditLimiter allows limit credits per clock minute.
func NewCreditLimiter(limit int) *CreditLimiter {
	return &CreditLimiter{limit: limit, window: time.Minute, now: time.Now}
}

// Acquire takes one credit, waiting for the next minute when the budget is spent.
func (l *CreditLimiter) Acquire(ctx context.Context) error {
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
