package daily

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"signalproof/app/alert"
	"signalproof/app/indicator"
	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/rule"
	"signalproof/app/store"
)

type countingSource struct {
	*fixtureSource
	series atomic.Int64
}

func (c *countingSource) TimeSeries(ctx context.Context, s, iv string, n int) ([]market.Candle, market.SeriesMeta, error) {
	c.series.Add(1)
	return c.fixtureSource.TimeSeries(ctx, s, iv, n)
}

func (c *countingSource) Indicator(ctx context.Context, s string, spec indicator.Spec, n int) ([]market.Point, error) {
	return c.fixtureSource.Indicator(ctx, s, spec, n)
}

func TestWorkerFiresOncePerFiringAndSharesCredits(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "w.db")
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	src := &countingSource{fixtureSource: loadFixture(t)}
	data := NewData(src, log)
	data.now = func() time.Time { return time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC) }

	rules := rule.NewService(rule.NewRepository(db))
	newWorker := func() *Worker {
		w := NewWorker(data, journal.New(db), time.Hour, log)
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
	for range 10 {
		var req rule.CreateRequest
		_ = json.Unmarshal([]byte(`{"symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"gt","right":{"value":0}}}`), &req)
		if _, err := rules.Create(ctx, "trader", req); err != nil {
			t.Fatal(err)
		}
	}
	w.pass(ctx)
	w.pass(ctx)
	count := func() int {
		as, err := alert.NewRepository(db).List(ctx, "trader", time.Time{}, 100)
		if err != nil {
			t.Fatal(err)
		}
		return len(as)
	}
	if n := count(); n != 10 {
		t.Fatalf("alerts = %d, want one per rule (10)", n)
	}
	if n := src.series.Load(); n != 1 {
		t.Errorf("time_series calls = %d, want 1 shared by all rules", n)
	}
	// Restart: a new worker with persisted cursors must not fire again.
	w2 := newWorker()
	for _, r := range mustAll(t, rules) {
		w2.rules[r.ID] = r
	}
	w2.pass(ctx)
	if n := count(); n != 10 {
		t.Fatalf("after restart alerts = %d, want 10", n)
	}
	as, _ := alert.NewRepository(db).List(ctx, "trader", time.Time{}, 1)
	if got := as[0].TriggeredAt.Format(time.DateOnly); got != "2026-12-11" {
		t.Errorf("triggered_at = %s, want the last closed candle 2026-12-11", got)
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

func TestWorkerRunsUntilCancelledAndForgetsRemovedRules(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "run.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	data := NewData(loadFixture(t), log)
	data.now = func() time.Time { return time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC) }
	w := NewWorker(data, journal.New(db), time.Hour, log)
	rules := rule.NewService(rule.NewRepository(db))
	rules.Watch(w)
	done := make(chan struct{})
	go func() { w.Run(ctx); close(done) }()

	// A price-only rule is a stream rule: the daily worker does not track it.
	streamRule, err := rules.Create(ctx, "trader", rule.CreateRequest{Symbols: []string{"AAPL"},
		Condition: json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"value":0}}`)})
	if err != nil {
		t.Fatal(err)
	}
	daily, err := rules.Create(ctx, "trader", rule.CreateRequest{Symbols: []string{"AAPL"},
		Condition: json.RawMessage(`{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"gt","right":{"value":0}}`)})
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		as, _ := alert.NewRepository(db).List(ctx, "trader", time.Time{}, 10)
		if len(as) == 1 && as[0].RuleID == daily.ID {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a new daily rule must be checked right away (kick), alerts = %v", as)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if s := w.Stats(); s.Rules != 1 {
		t.Errorf("daily rules = %d, want 1 (stream rule %s is not tracked)", s.Rules, streamRule.ID)
	}
	if err := rules.Delete(ctx, "trader", daily.ID); err != nil {
		t.Fatal(err)
	}
	if s := w.Stats(); s.Rules != 0 {
		t.Errorf("after delete daily rules = %d", s.Rules)
	}
	w.mu.Lock()
	left := len(w.states)
	w.mu.Unlock()
	if left != 0 {
		t.Errorf("%d states kept for a deleted rule", left)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run does not return after cancel")
	}
}
