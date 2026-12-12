package stream

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/rule"
	"signalproof/app/store"
)

// failingWarmer fails with err the first n calls, then answers like flatWarmer.
type failingWarmer struct {
	flatWarmer
	mu  sync.Mutex
	n   int
	err error
	all int
}

func (w *failingWarmer) TimeSeries(ctx context.Context, s, iv string, n int) ([]market.Candle, market.SeriesMeta, error) {
	w.mu.Lock()
	w.all++
	if w.n > 0 {
		w.n--
		w.mu.Unlock()
		return nil, market.SeriesMeta{}, w.err
	}
	w.mu.Unlock()
	return w.flatWarmer.TimeSeries(ctx, s, iv, n)
}

func (w *failingWarmer) calls() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.all
}

func liveEngine(t *testing.T, w Warmer) (*Engine, *harness) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "warm.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	e := New(NewRepository(db, journal.New(db)), w, &recordingSubs{subscribed: map[string]int{}}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	rules := rule.NewService(rule.NewRepository(db))
	rules.Watch(e)
	return e, &harness{t: t, db: db, engine: e, rules: rules}
}

func TestWarmupIsRetriedAfterATransientFailure(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out the first 5 s backoff")
	}
	w := &failingWarmer{flatWarmer: flatWarmer{close: 100}, n: 1, err: errors.New("twelve data 429: credits exhausted")}
	e, h := liveEngine(t, w)
	h.rule("u", `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":`+sma2+`}}`)
	deadline := time.Now().Add(10 * time.Second)
	for e.needsWarm("BTC/USD", "1min") {
		if time.Now().After(deadline) {
			t.Fatalf("not warmed after a failed fetch (calls = %d): the indicator would stay unknown", w.calls())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if w.calls() != 2 {
		t.Errorf("fetches = %d, want 2 (one failure, one retry)", w.calls())
	}
}

func TestWarmupGivesUpOnAnUnknownSymbol(t *testing.T) {
	w := &failingWarmer{flatWarmer: flatWarmer{close: 100}, n: 100, err: market.ErrNotFound}
	e, h := liveEngine(t, w)
	h.rule("u", `{"symbols":["NOPE/USD"],"condition":{"left":{"price":{}},"op":"gt","right":`+sma2+`}}`)
	eventually(t, "first fetch", func() bool { return w.calls() >= 1 })
	time.Sleep(200 * time.Millisecond)
	if w.calls() != 1 {
		t.Errorf("fetches = %d, want 1: retrying a symbol that does not exist only burns credits", w.calls())
	}
	if !e.needsWarm("NOPE/USD", "1min") {
		t.Error("the series must stay unwarmed (its indicator unknown), not be filled with nothing")
	}
}
