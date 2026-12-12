package stream

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"signalproof/app/indicator"
	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/rule"
	"signalproof/app/store"
)

// flatWarmer returns closed 1-minute candles at a constant price, as /time_series would.
type flatWarmer struct {
	mu    sync.Mutex
	calls int
	close float64
}

func (w *flatWarmer) TimeSeries(_ context.Context, _, _ string, n int) ([]market.Candle, market.SeriesMeta, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	now := time.Now().UTC().Truncate(time.Minute)
	out := make([]market.Candle, 0, n)
	for i := n; i >= 2; i-- {
		out = append(out, market.Candle{Time: now.Add(-time.Duration(i) * time.Minute), Close: w.close})
	}
	return out, market.SeriesMeta{Type: "Digital Currency"}, nil
}

type recordingSubs struct {
	mu         sync.Mutex
	subscribed map[string]int
}

func (r *recordingSubs) Subscribe(s ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, x := range s {
		r.subscribed[x]++
	}
}

func (r *recordingSubs) Unsubscribe(s ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, x := range s {
		r.subscribed[x]--
	}
}

func (r *recordingSubs) count(sym string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.subscribed[sym]
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLiveSymbolWarmsUpSubscribesAndFiresOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "live.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	warmer := &flatWarmer{close: 100}
	subs := &recordingSubs{subscribed: map[string]int{}}
	e := New(NewRepository(db, journal.New(db)), warmer, subs, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := e.Start(ctx); err != nil {
		t.Fatal(err)
	}
	rules := rule.NewService(rule.NewRepository(db))
	rules.Watch(e)
	h := &harness{t: t, db: db, engine: e, rules: rules}

	// Two rules on the same live series share one warm-up and one subscription.
	id := h.rule("u1", `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1min","time_period":5}}}}`)
	h.rule("u2", `{"symbols":["BTC/USD"],"condition":{"left":{"indicator":{"name":"sma","interval":"1min","time_period":5}},"op":"gte","right":{"value":100}}}`)
	if n := subs.count("BTC/USD"); n != 2 {
		t.Fatalf("subscriptions held = %d, want one per rule (2)", n)
	}
	eventually(t, "warm-up", func() bool { return !e.needsWarm("BTC/USD", "1min") })
	if warmer.calls != 1 {
		t.Errorf("warm-ups = %d, want 1 shared by both rules", warmer.calls)
	}

	minute := time.Now().UTC().Truncate(time.Minute)
	for _, p := range []float64{101, 102, 103} {
		e.Live(market.Tick{Symbol: "BTC/USD", Price: p, Time: minute, Received: time.Now().UTC()})
	}
	eventually(t, "alerts", func() bool { return len(h.alerts("u1")) == 1 && len(h.alerts("u2")) == 1 })
	time.Sleep(50 * time.Millisecond)
	as := h.alerts("u1")
	if len(as) != 1 || as[0].Values["price"] != 101 || as[0].Values["sma(1min,time_period=5)"] != 100 {
		t.Fatalf("alerts = %+v, want one firing at price 101 above the warmed-up SMA 100", as)
	}
	if d := as[0].TriggeredAt.Sub(minute); d <= 0 || d > time.Minute+time.Second {
		t.Errorf("triggered_at %s should be the receive time inside the tick's minute %s", as[0].TriggeredAt, minute)
	}

	// EVAL: ticks must never reach a live symbol, and deleting a rule releases its subscription.
	e.Live(market.Tick{Symbol: "EVAL:X", Price: 1, Time: minute})
	if err := rules.Delete(ctx, "u1", id); err != nil {
		t.Fatal(err)
	}
	if n := subs.count("BTC/USD"); n != 1 {
		t.Errorf("subscriptions after delete = %d, want 1", n)
	}
	if q := slices.IndexFunc(e.Quotes(), func(q SymbolQuote) bool { return q.Symbol == "EVAL:X" }); q >= 0 {
		t.Errorf("a live EVAL: tick created a symbol")
	}
}

func TestLatePriceCorrectsTheClosedCandle(t *testing.T) {
	m := time.Date(2026, 12, 12, 15, 4, 0, 0, time.UTC)
	sr := newSeries("1min")
	five := newSeries("5min")
	spec := mustSpec(t, `{"name":"sma","interval":"1min","time_period":2}`)
	if err := sr.addIndicator(spec); err != nil {
		t.Fatal(err)
	}
	s := &symbol{Name: "BTC/USD", Series: map[string]*series{"1min": sr, "5min": five}, rules: map[string]*ruleEntry{}}
	for i, p := range []float64{10, 20, 30} { // closes 15:04 (10) and 15:05 (20); 15:06 is in progress
		s.observe(m.Add(time.Duration(i)*time.Minute), p)
	}
	if v, _ := (env{s}).Indicator(spec); v != 15 {
		t.Fatalf("sma before correction = %v, want 15", v)
	}
	if !s.isCorrection(m.Add(time.Minute)) || s.isCorrection(m.Add(2*time.Minute)) {
		t.Fatal("a price for 15:05 is a correction while 15:06 is in progress; one for 15:06 is not")
	}
	if !s.correct(m.Add(time.Minute), 40) {
		t.Fatal("the correction of 15:05 must change its closed candle")
	}
	if v, _ := (env{s}).Indicator(spec); v != 25 {
		t.Errorf("sma after correction = %v, want (10+40)/2 = 25", v)
	}
	if sr.Close != 30 || s.Price != 30 {
		t.Errorf("the candle in progress and the latest price must keep 30, got %v and %v", sr.Close, s.Price)
	}
	if len(five.Bars) != 1 || five.Bars[0].Close != 10 || five.Close != 30 {
		t.Errorf("5min: 15:05 belongs to the candle in progress, so the closed 15:00 candle keeps 10: %+v", five)
	}
	// A correction of 15:04, the last minute of the closed 15:00 candle, does reach it.
	s.correct(m, 12)
	if five.Bars[0].Close != 12 {
		t.Errorf("5min close after correcting its last minute = %v, want 12", five.Bars[0].Close)
	}
}

func mustSpec(t *testing.T, js string) indicator.Spec {
	t.Helper()
	s, err := indicator.ParseSpec([]byte(js))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestHistoryKeepsOnePricePerSecondInABoundedRing(t *testing.T) {
	var h history
	t0 := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	h.add(t0, 1)
	h.add(t0.Add(300*time.Millisecond), 2) // same second: replaces
	if pts := h.points(); len(pts) != 1 || pts[0][1] != 2 {
		t.Fatalf("points = %v", pts)
	}
	for i := 1; i <= historySize+10; i++ {
		h.add(t0.Add(time.Duration(i)*time.Second), float64(i))
	}
	pts := h.points()
	if len(pts) != historySize || pts[0][1] != 11 || pts[len(pts)-1][1] != historySize+10 {
		t.Errorf("ring holds %d points from %v to %v", len(pts), pts[0], pts[len(pts)-1])
	}
}
