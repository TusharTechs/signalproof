package stream

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"signalproof/app/alert"
	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/rule"
	"signalproof/app/store"
)

type noWarm struct{}

func (noWarm) TimeSeries(context.Context, string, string, int) ([]market.Candle, market.SeriesMeta, error) {
	return nil, market.SeriesMeta{}, errors.New("no warm-up in tests")
}

type noSubs struct{}

func (noSubs) Subscribe(...string)   {}
func (noSubs) Unsubscribe(...string) {}

type harness struct {
	t      *testing.T
	db     *sql.DB
	path   string
	engine *Engine
	rules  *rule.Service
	cancel context.CancelFunc
}

func newHarness(t *testing.T, path string) *harness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	db, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := New(NewRepository(db, journal.New(db)), noWarm{}, noSubs{}, log)
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	rs := rule.NewService(rule.NewRepository(db))
	rs.Watch(e)
	if _, err := rs.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, db: db, path: path, engine: e, rules: rs, cancel: cancel}
	t.Cleanup(h.close)
	return h
}

func (h *harness) close() {
	h.cancel()
	_ = h.db.Close()
}

// restart simulates kill -9: drop all in-memory state and start from the database.
func (h *harness) restart() *harness {
	h.close()
	return newHarness(h.t, h.path)
}

func (h *harness) rule(user, js string) string {
	h.t.Helper()
	var req rule.CreateRequest
	if err := json.Unmarshal([]byte(js), &req); err != nil {
		h.t.Fatal(err)
	}
	r, err := h.rules.Create(context.Background(), user, req)
	if err != nil {
		h.t.Fatal(err)
	}
	return r.ID
}

var t0 = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

func tick(sym string, price float64, offset time.Duration) market.Tick {
	return market.Tick{Symbol: sym, Price: price, Time: t0.Add(offset)}
}

func (h *harness) send(ticks ...market.Tick) {
	h.t.Helper()
	if err := h.engine.Eval(context.Background(), ticks); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) alerts(user string) []alert.Alert {
	h.t.Helper()
	as, err := alert.NewRepository(h.db).List(context.Background(), user, time.Time{}, 1000)
	if err != nil {
		h.t.Fatal(err)
	}
	return as
}

func TestAlwaysTrueFiresOnceAcrossRestart(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "t.db"))
	h.rule("u1", `{"name":"always","symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	h.send(tick("EVAL:A", 1, 0), tick("EVAL:A", 2, time.Second), tick("EVAL:A", 3, 2*time.Second))
	if n := len(h.alerts("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1", n)
	}
	h = h.restart()
	h.send(tick("EVAL:A", 4, 3*time.Second))
	as := h.alerts("u1")
	if len(as) != 1 {
		t.Fatalf("after restart alerts = %d, want 1", len(as))
	}
	if !as[0].TriggeredAt.Equal(t0) {
		t.Errorf("triggered_at = %v, want tick time %v", as[0].TriggeredAt, t0)
	}
	if len(h.alerts("u2")) != 0 {
		t.Error("another user sees alerts")
	}
}

func TestCrossingStateSurvivesRestart(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "t.db"))
	h.rule("u", `{"symbols":["EVAL:X"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`)
	h.send(tick("EVAL:X", 1.0849, 0))
	h = h.restart()
	h.send(tick("EVAL:X", 1.0852, 400*time.Millisecond))
	as := h.alerts("u")
	if len(as) != 1 || as[0].Values["price"] != 1.0852 {
		t.Fatalf("alerts = %+v, want one crossing at 1.0852", as)
	}
}

func TestOutOfOrderRejectsWholeRequest(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "t.db"))
	h.rule("u", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	h.send(tick("EVAL:A", 1, time.Second))
	err := h.engine.Eval(context.Background(), []market.Tick{tick("EVAL:B", 5, 0), tick("EVAL:A", 1, 0)})
	var te *TickError
	if !errors.As(err, &te) {
		t.Fatalf("err = %v, want TickError", err)
	}
	if got := h.engine.lastTS("EVAL:B"); !got.IsZero() {
		t.Errorf("EVAL:B was applied despite the rejected request")
	}
	if err := h.engine.Eval(context.Background(), []market.Tick{tick("EVAL:A", 1, time.Second)}); err != nil {
		t.Errorf("equal timestamp must be accepted: %v", err)
	}
	if err := h.engine.Eval(context.Background(), []market.Tick{{Symbol: "AAPL", Price: 1, Time: t0}}); err == nil {
		t.Error("non-EVAL symbol must be rejected")
	}
}

func TestStreamIndicatorOnClosedCandles(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "t.db"))
	// SMA(2) over 1min candles crosses above 10 only after two closed candles average > 10.
	h.rule("u", `{"symbols":["EVAL:I"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":10}}}`)
	h.send(
		tick("EVAL:I", 9, 0), tick("EVAL:I", 12, 30*time.Second), // candle 15:00 closes at 12
		tick("EVAL:I", 50, 61*time.Second), // closes 15:00 candle; one candle only: not ready
		tick("EVAL:I", 9, 90*time.Second),  // 15:01 candle in progress at 9
	)
	if n := len(h.alerts("u")); n != 0 {
		t.Fatalf("fired with an open candle: %d alerts", n)
	}
	h.send(tick("EVAL:I", 9.5, 121*time.Second)) // closes 15:01 at 9: sma = (12+9)/2 = 10.5 > 10
	as := h.alerts("u")
	if len(as) != 1 || !as[0].TriggeredAt.Equal(t0.Add(121*time.Second)) {
		t.Fatalf("alerts = %+v", as)
	}
	// Restart keeps candles: a rule created afterwards sees the history.
	h = h.restart()
	h.rule("u2", `{"symbols":["EVAL:I"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"lt","right":{"value":11}}}`)
	h.send(tick("EVAL:I", 9.5, 125*time.Second))
	if n := len(h.alerts("u2")); n != 1 {
		t.Fatalf("rule created after restart: %d alerts, want 1", n)
	}
}

func TestManyRulesOnlyOwnSymbol(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "t.db"))
	for i := range 200 {
		sym := fmt.Sprintf("EVAL:S%d", i%20)
		h.rule(fmt.Sprintf("u%d", i%7), fmt.Sprintf(`{"symbols":[%q],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":%d}}}`, sym, 100+i%3))
	}
	var ticks []market.Tick
	for i := range 20 {
		sym := fmt.Sprintf("EVAL:S%d", i)
		ticks = append(ticks, tick(sym, 99, 0), tick(sym, 105, time.Second))
	}
	h.send(ticks...)
	total := 0
	for u := range 7 {
		total += len(h.alerts(fmt.Sprintf("u%d", u)))
	}
	if total != 200 {
		t.Fatalf("alerts = %d, want 200 (one per rule)", total)
	}
}

func TestCrossingUsesTickBeforeRuleExisted(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "t.db"))
	h.send(tick("EVAL:X", 1.0849, 0))
	h.rule("u1", `{"symbols":["EVAL:X"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`)
	h.send(tick("EVAL:X", 1.0852, time.Second))
	if n := len(h.alerts("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1: the previous tick was below the level", n)
	}
	// A rule created while the price is already above must wait for a real crossing.
	h.rule("u2", `{"symbols":["EVAL:X"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`)
	h.send(tick("EVAL:X", 1.0860, 2*time.Second))
	if n := len(h.alerts("u2")); n != 0 {
		t.Fatalf("alerts = %d, want 0 without a crossing", n)
	}
}

func TestEvalCommitSurvivesClientDisconnect(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "t.db"))
	h.rule("u1", `{"symbols":["EVAL:C"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = h.engine.Eval(ctx, []market.Tick{tick("EVAL:C", 1, 0)})
	if n := len(h.alerts("u1")); n != 1 {
		t.Fatalf("alerts = %d, want 1 even though the request context was cancelled", n)
	}
}

func TestTickTimeIsArrivalForLiveTicks(t *testing.T) {
	minute := time.Date(2026, 12, 12, 15, 4, 0, 0, time.UTC)
	recv := minute.Add(37*time.Second + 120*time.Millisecond)
	if got := tickTime("BTC/USD", market.Tick{Time: minute, Received: recv}); !got.Equal(recv) {
		t.Errorf("live tick time = %s, want the receive time inside the provider's minute", got)
	}
	if late := minute.Add(5 * time.Minute); !tickTime("BTC/USD", market.Tick{Time: minute, Received: late}).Equal(late) {
		t.Errorf("the moment of a live price is its arrival, also when its minute is older")
	}
	if got := tickTime("EVAL:A", market.Tick{Time: minute, Received: recv}); !got.Equal(minute) {
		t.Errorf("EVAL: tick time = %s, want its own timestamp", got)
	}
}

func TestFailedCommitStopsTheEngine(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "t.db"))
	h.rule("u1", `{"symbols":["EVAL:F"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	var stopped error
	h.engine.failStop = func(err error) { stopped = err }
	_ = h.db.Close() // the disk goes away
	if err := h.engine.Eval(context.Background(), []market.Tick{tick("EVAL:F", 1, 0)}); err == nil {
		t.Fatal("eval succeeded without a database")
	}
	if stopped == nil {
		t.Fatal("a failed commit must stop the engine so it restarts from the last commit")
	}
}
