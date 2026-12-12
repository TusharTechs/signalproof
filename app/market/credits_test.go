package market

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// budgetServer mimics the API's per-minute credit window (scaled down to window)
// and answers 429 once more than limit requests arrive in one window.
type budgetServer struct {
	window time.Duration
	limit  int

	mu        sync.Mutex
	slot      int64
	used      int
	maxInSlot int
	served    atomic.Int64
	limited   atomic.Int64
}

func (b *budgetServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	if s := time.Now().UnixNano() / int64(b.window); s != b.slot {
		b.slot, b.used = s, 0
	}
	b.used++
	over := b.used > b.limit
	if !over && b.used > b.maxInSlot {
		b.maxInSlot = b.used
	}
	b.mu.Unlock()
	if over {
		b.limited.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`)
		return
	}
	b.served.Add(1)
	_, _ = fmt.Fprintf(w, `{"symbol":%q,"status":"ok"}`, r.URL.Query().Get("symbol"))
}

// burst sends calls requests from 64 goroutines, as thousands of symbols do.
func burst(t *testing.T, srv *budgetServer, ourLimit, calls int) {
	t.Helper()
	ts := httptest.NewServer(srv)
	defer ts.Close()
	lim := NewCreditLimiter(ourLimit)
	lim.window = srv.window
	c := NewClient(ts.URL, "test-key", lim, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	jobs := make(chan int)
	var failed atomic.Int64
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				if _, err := c.Endpoint(ctx, "statistics", fmt.Sprintf("SYM%d", i)); err != nil {
					failed.Add(1)
				}
			}
		}()
	}
	for i := range calls {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if failed.Load() != 0 || srv.served.Load() != int64(calls) {
		t.Fatalf("failed %d, served %d of %d", failed.Load(), srv.served.Load(), calls)
	}
}

func TestCreditBudgetUnderLoadNeverHitsTheLimit(t *testing.T) {
	srv := &budgetServer{window: 100 * time.Millisecond, limit: 25}
	burst(t, srv, 25, 600)
	if srv.limited.Load() != 0 || srv.maxInSlot > 25 {
		t.Errorf("429s = %d, max per window = %d: the limiter should keep every window within 25", srv.limited.Load(), srv.maxInSlot)
	}
}

func TestCreditBudgetSharedKeyWaitsOut429s(t *testing.T) {
	// Someone else spends part of the key's credits: the server allows fewer than
	// we budget. Calls must be delayed, never fail.
	srv := &budgetServer{window: 100 * time.Millisecond, limit: 10}
	burst(t, srv, 25, 300)
	if srv.limited.Load() == 0 {
		t.Errorf("expected some 429s from the smaller real budget")
	}
}

func TestBudgetCapsOnePartButNotTheOthers(t *testing.T) {
	total := NewCreditLimiter(20)
	total.window = 200 * time.Millisecond
	backtests := total.Budget("backtests", 5)
	warmups := total.Budget("stream_warmups", 15)
	time.Sleep(total.untilNext(time.Now())) // start at the beginning of a window

	// A burst of backtests can take only its cap within one window...
	btCtx, cancel := context.WithTimeout(WithBudget(context.Background(), backtests), 20*time.Millisecond)
	defer cancel()
	got := 0
	for total.Acquire(btCtx) == nil {
		got++
	}
	if got != 5 {
		t.Fatalf("backtests took %d credits in one window, want their cap of 5", got)
	}
	// ...and warm-ups still get theirs right away, without waiting for the next window.
	start := time.Now()
	wCtx := WithBudget(context.Background(), warmups)
	for range 15 {
		if err := total.Acquire(wCtx); err != nil {
			t.Fatal(err)
		}
	}
	if waited := time.Since(start); waited > 100*time.Millisecond {
		t.Errorf("warm-ups waited %s behind backtests", waited)
	}
	stats := map[string]BudgetStats{}
	for _, b := range total.Budgets() {
		stats[b.Name] = b
	}
	if stats["backtests"].UsedEver != 5 || stats["stream_warmups"].UsedEver != 15 {
		t.Errorf("budget stats = %+v", stats)
	}
}
