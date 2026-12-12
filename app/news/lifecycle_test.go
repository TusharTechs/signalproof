package news

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"signalproof/app/alert"
	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/rule"
	"signalproof/app/store"
)

type flakyFeed struct {
	fakeFeed
	fail sync.Map // symbol -> bool
}

func (f *flakyFeed) News(ctx context.Context, symbol string, n int) ([]market.NewsItem, error) {
	if v, ok := f.fail.Load(symbol); ok && v.(bool) {
		f.mu.Lock()
		f.calls++
		f.mu.Unlock()
		return nil, errors.New("upstream timeout")
	}
	return f.fakeFeed.News(ctx, symbol, n)
}

func TestNewsWorkerLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "life.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	feed := &flakyFeed{fakeFeed: fakeFeed{items: map[string][]market.NewsItem{}}}
	feed.fail.Store("TSLA", true)
	w := NewWorker(feed, journal.New(db), time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil)))
	rules := rule.NewService(rule.NewRepository(db))
	rules.Watch(w)
	create := func(body string) rule.Rule {
		var req rule.CreateRequest
		if err := json.Unmarshal([]byte(body), &req); err != nil {
			t.Fatal(err)
		}
		r, err := rules.Create(ctx, "reader", req)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	create(`{"symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`) // a stream rule: ignored here
	both := create(`{"symbols":["AAPL","TSLA"],"condition":{"news":{}}}`)
	if s := w.Stats(); s.Rules != 1 {
		t.Fatalf("news rules = %d, want 1", s.Rules)
	}

	feed.publish("AAPL", market.NewsItem{ID: "a1", Time: time.Now().UTC().Add(time.Second), Title: "Apple ships"})
	feed.publish("TSLA", market.NewsItem{ID: "t1", Time: time.Now().UTC().Add(time.Second), Title: "Tesla ships"})
	w.Poll(ctx) // one symbol failing must not hold up the other
	as, _ := alert.NewRepository(db).List(ctx, "reader", time.Time{}, 10)
	if len(as) != 1 || as[0].Symbol != "AAPL" {
		t.Fatalf("alerts = %v, want AAPL's despite TSLA failing", as)
	}
	if s := w.Stats(); s.Failures == 0 || s.LastRun.IsZero() {
		t.Errorf("stats = %+v, want the failure counted", s)
	}
	feed.fail.Store("TSLA", false) // the next poll catches up
	w.Poll(ctx)
	if as, _ = alert.NewRepository(db).List(ctx, "reader", time.Time{}, 10); len(as) != 2 {
		t.Fatalf("after recovery alerts = %d, want 2", len(as))
	}

	if err := rules.Delete(ctx, "reader", both.ID); err != nil {
		t.Fatal(err)
	}
	before := w.Stats().Polls
	feed.publish("AAPL", market.NewsItem{ID: "a2", Time: time.Now().UTC().Add(3 * time.Second), Title: "Apple again"})
	if n := w.Poll(ctx); n != 0 || w.Stats().Polls != before {
		t.Errorf("polled %d symbols after the only news rule was deleted, want 0 (no credits spent)", n)
	}
	w.mu.Lock()
	left := len(w.states)
	w.mu.Unlock()
	if left != 0 {
		t.Errorf("%d states kept for a deleted rule", left)
	}
	done := make(chan struct{}) // Run loads the persisted state and polls until cancelled
	go func() { w.Run(ctx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run does not return after cancel")
	}
}
