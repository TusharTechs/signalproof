package news

import (
	"context"
	"encoding/json"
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

type fakeFeed struct {
	mu    sync.Mutex
	items map[string][]market.NewsItem
	calls int
}

func (f *fakeFeed) News(_ context.Context, symbol string, _ int) ([]market.NewsItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return append([]market.NewsItem(nil), f.items[symbol]...), nil
}

func (f *fakeFeed) publish(symbol string, it market.NewsItem) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.items[symbol] = append([]market.NewsItem{it}, f.items[symbol]...) // newest first, like the API
}

func TestNewsFiresOncePerFreshItemAcrossRestart(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "n.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	created := time.Now().UTC()

	feed := &fakeFeed{items: map[string][]market.NewsItem{
		"MSFT": {{ID: "old-1", Time: created.Add(-48 * time.Hour), Title: "Microsoft announces quarterly dividend"}},
	}}
	rules := rule.NewService(rule.NewRepository(db))
	newWorker := func() *Worker {
		w := NewWorker(feed, journal.New(db), time.Hour, log)
		states, err := journal.New(db).States(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for k, st := range states {
			st := st
			w.states[k] = &st
		}
		return w
	}
	w := newWorker()
	rules.Watch(w)
	create := func(cond string) rule.Rule {
		var req rule.CreateRequest
		if err := json.Unmarshal([]byte(`{"symbols":["MSFT"],"condition":`+cond+`}`), &req); err != nil {
			t.Fatal(err)
		}
		r, err := rules.Create(ctx, "reader", req)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	all := create(`{"news": {}}`)
	dividends := create(`{"news": {"contains": "DIVIDEND"}}`)
	count := func() map[string]int {
		as, err := alert.NewRepository(db).List(ctx, "reader", time.Time{}, 100)
		if err != nil {
			t.Fatal(err)
		}
		n := map[string]int{}
		for _, a := range as {
			n[a.RuleID]++
			if a.Info["title"] == "" || a.Info["news_id"] == "" {
				t.Errorf("alert %s has no news info: %v", a.AlertID, a.Info)
			}
		}
		return n
	}

	w.Poll(ctx)
	if n := count(); len(n) != 0 {
		t.Fatalf("news published before the rule fired: %v", n)
	}
	feed.publish("MSFT", market.NewsItem{ID: "new-1", Time: time.Now().UTC().Add(time.Second), Title: "Microsoft opens a new data center"})
	feed.publish("MSFT", market.NewsItem{ID: "new-2", Time: time.Now().UTC().Add(2 * time.Second), Title: "Microsoft raises its dividend"})
	w.Poll(ctx)
	w.Poll(ctx)
	if n := count(); n[all.ID] != 2 || n[dividends.ID] != 1 {
		t.Fatalf("alerts = %v, want 2 for the plain rule and 1 for the dividend filter", n)
	}
	if feed.calls != 3 {
		t.Errorf("feed calls = %d, want one per poll shared by both rules (3)", feed.calls)
	}

	// Restart: persisted seen ids prevent repeats.
	w2 := newWorker()
	for _, r := range mustAll(t, rules) {
		w2.RuleAdded(r)
	}
	w2.Poll(ctx)
	if n := count(); n[all.ID] != 2 || n[dividends.ID] != 1 {
		t.Fatalf("after restart alerts = %v, want unchanged", n)
	}
}

func mustAll(t *testing.T, s *rule.Service) []rule.Rule {
	t.Helper()
	rs, err := s.All(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return rs
}
