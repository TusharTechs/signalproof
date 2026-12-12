package stream

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"signalproof/app/journal"
	"signalproof/app/rule"
	"signalproof/app/store"
)

const sma2 = `{"indicator":{"name":"sma","interval":"1min","time_period":2}}`

func TestRulesShareAnIndicatorUntilTheLastOneGoes(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "share.db"))
	gone := h.rule("a", `{"symbols":["EVAL:S"],"condition":{"left":`+sma2+`,"op":"gt","right":{"value":10}}}`)
	h.rule("b", `{"symbols":["EVAL:S"],"condition":{"left":`+sma2+`,"op":"gt","right":{"value":10}}}`)
	h.send(tick("EVAL:S", 12, 0), tick("EVAL:S", 12, 61*time.Second)) // one closed candle
	if err := h.rules.Delete(context.Background(), "a", gone); err != nil {
		t.Fatal(err)
	}
	// The second candle closes after the first rule is gone: the shared SMA must still
	// hold the first candle, or rule b would wait one more candle.
	h.send(tick("EVAL:S", 12, 121*time.Second))
	if n := len(h.alerts("b")); n != 1 {
		t.Fatalf("rule b alerts = %d, want 1: deleting rule a broke the indicator it shared", n)
	}
	if n := len(h.alerts("a")); n != 0 {
		t.Errorf("deleted rule a fired %d times", n)
	}
	// A rule added later on the same EVAL series is replayed from the kept candles.
	h.rule("c", `{"symbols":["EVAL:S"],"condition":{"left":`+sma2+`,"op":"gt","right":{"value":11}}}`)
	h.send(tick("EVAL:S", 12, 125*time.Second))
	if n := len(h.alerts("c")); n != 1 {
		t.Errorf("rule c alerts = %d, want 1 right away from the replayed candles", n)
	}
}

func TestDeletingTheLastLiveRuleReleasesTheSymbol(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "release.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	subs := &recordingSubs{subscribed: map[string]int{}}
	e := New(NewRepository(db, journal.New(db)), &flatWarmer{close: 100}, subs, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	rules := rule.NewService(rule.NewRepository(db))
	rules.Watch(e)
	h := &harness{t: t, db: db, engine: e, rules: rules}
	a := h.rule("u", `{"symbols":["ETH/USD","SOL/USD"],"condition":{"left":{"price":{}},"op":"gt","right":`+sma2+`}}`)
	b := h.rule("u", `{"symbols":["ETH/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`)
	eventually(t, "warm-up", func() bool { return !e.needsWarm("ETH/USD", "1min") && !e.needsWarm("SOL/USD", "1min") })
	if err := rules.Delete(ctx, "u", a); err != nil {
		t.Fatal(err)
	}
	if subs.count("SOL/USD") != 0 || subs.count("ETH/USD") != 1 {
		t.Fatalf("subscriptions = %v, want SOL released and ETH kept for rule b", subs.subscribed)
	}
	if _, ok := e.History("SOL/USD"); ok {
		t.Error("SOL/USD is still held in memory with no rule on it")
	}
	if _, ok := e.History("ETH/USD"); !ok {
		t.Error("ETH/USD was dropped while rule b still watches it")
	}
	hasSeries := func(sym string) bool {
		res := make(chan bool, 1)
		e.do(sym, func(sh *shard) {
			s, ok := sh.symbols[sym]
			res <- ok && s.Series["1min"] != nil
		})
		return <-res
	}
	if hasSeries("ETH/USD") {
		t.Error("ETH/USD still keeps the 1min candles only the deleted rule needed")
	}
	if err := rules.Delete(ctx, "u", b); err != nil {
		t.Fatal(err)
	}
	if subs.count("ETH/USD") != 0 {
		t.Errorf("ETH/USD subscriptions = %d after its last rule, want 0", subs.count("ETH/USD"))
	}
	if s := e.Stats(); s.RulePairs != 0 {
		t.Errorf("rule-symbol pairs = %d, want 0", s.RulePairs)
	}
}
