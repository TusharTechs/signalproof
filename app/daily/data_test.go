package daily

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"signalproof/app/indicator"
	"signalproof/app/market"
)

// scripted answers with a fixed sequence of errors before it succeeds.
type scripted struct {
	failures  []error
	calls     int
	meta      market.SeriesMeta
	docs      map[string]any
	endpoints int
}

func (s *scripted) TimeSeries(context.Context, string, string, int) ([]market.Candle, market.SeriesMeta, error) {
	s.calls++
	if len(s.failures) > 0 {
		err := s.failures[0]
		s.failures = s.failures[1:]
		return nil, market.SeriesMeta{}, err
	}
	return []market.Candle{{Date: "2026-12-10", Close: 1}, {Date: "2026-12-11", Close: 2}}, s.meta, nil
}

func (s *scripted) Indicator(context.Context, string, indicator.Spec, int) ([]market.Point, error) {
	return nil, nil
}

func (s *scripted) Endpoint(_ context.Context, endpoint, _ string) (any, error) {
	s.endpoints++
	if d, ok := s.docs[endpoint]; ok {
		return d, nil
	}
	return nil, &market.APIError{Code: 403, Message: "not available on your plan"}
}

func newData(src Source) *Data {
	d := NewData(src, slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.now = func() time.Time { return time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC) }
	return d
}

func TestTransientErrorsAreRetriedMissingDataIsRemembered(t *testing.T) {
	ctx := context.Background()
	src := &scripted{failures: []error{errors.New("connection reset")}, meta: market.SeriesMeta{Type: "Digital Currency"}}
	d := newData(src)
	if _, err := d.Candles(ctx, "BTC/USD"); err == nil {
		t.Fatal("the first call fails")
	}
	cs, err := d.Candles(ctx, "BTC/USD")
	if err != nil || len(cs) != 2 {
		t.Fatalf("a transient failure must not be cached: %v %v", cs, err)
	}
	if _, _ = d.Candles(ctx, "BTC/USD"); src.calls != 2 {
		t.Errorf("calls = %d, want 2: a good answer is cached", src.calls)
	}

	missing := &scripted{failures: []error{market.ErrNotFound, market.ErrNotFound}}
	dm := newData(missing)
	for range 3 {
		if _, err := dm.Candles(ctx, "NOPE"); !errors.Is(err, market.ErrNotFound) {
			t.Fatalf("err = %v", err)
		}
	}
	if missing.calls != 1 {
		t.Errorf("calls = %d, want 1: no data is an answer, not something to ask again every pass", missing.calls)
	}
}

func TestFieldPaths(t *testing.T) {
	ctx := context.Background()
	src := &scripted{meta: market.SeriesMeta{Type: "Common Stock", Timezone: "America/New_York"}, docs: map[string]any{
		"earnings":   map[string]any{"earnings": []any{map[string]any{"surprise_prc": "4.5", "eps_actual": 1.2}}},
		"statistics": map[string]any{"statistics": map[string]any{"valuations_metrics": map[string]any{"trailing_pe": 31.7}}},
	}}
	d := newData(src)
	for _, c := range []struct {
		path string
		want float64
		ok   bool
	}{
		{"earnings.earnings.0.surprise_prc", 4.5, true}, // numbers in strings, as the API sends them
		{"earnings.earnings.0.eps_actual", 1.2, true},
		{"earnings.earnings.1.eps_actual", 0, false}, // past the end
		{"earnings.earnings.x.eps_actual", 0, false}, // not an index
		{"earnings.earnings.0.missing", 0, false},
		{"statistics.statistics.valuations_metrics.trailing_pe", 31.7, true},
		{"income_statement.income_statement.0.sales", 0, false}, // 403 from the API: unknown, not an error
	} {
		v, ok, err := d.Field(ctx, "AAPL", c.path)
		if err != nil || ok != c.ok || v != c.want {
			t.Errorf("%s = %v %v %v, want %v %v", c.path, v, ok, err, c.want, c.ok)
		}
	}
	before := src.endpoints
	_, _, _ = d.Field(ctx, "AAPL", "earnings.earnings.0.eps_actual")
	if src.endpoints != before {
		t.Error("fundamentals must be cached between passes")
	}
}

func TestCompanyReportsDoNotExistForFunds(t *testing.T) {
	for _, typ := range []string{"ETF", "Mutual Fund", "Digital Currency", "Physical Currency", "Index"} {
		src := &scripted{meta: market.SeriesMeta{Type: typ}, docs: map[string]any{
			"earnings": map[string]any{"earnings": []any{map[string]any{"surprise_prc": 13.45}}},
		}}
		if _, ok, err := newData(src).Field(context.Background(), "X", "earnings.earnings.0.surprise_prc"); ok || err != nil {
			t.Errorf("%s: earnings must be missing, got ok=%v err=%v", typ, ok, err)
		}
	}
}

func TestPickOutputDefaults(t *testing.T) {
	for _, c := range []struct {
		vals map[string]float64
		spec indicator.Spec
		want float64
		ok   bool
	}{
		{map[string]float64{"macd": 1, "macd_signal": 2, "macd_hist": -1}, indicator.Spec{Name: "macd"}, 1, true},
		{map[string]float64{"upper_band": 3, "middle_band": 2, "lower_band": 1}, indicator.Spec{Name: "bbands"}, 3, true},
		{map[string]float64{"slow_k": 80, "slow_d": 70}, indicator.Spec{Name: "stoch"}, 70, true}, // first by name, stable
		{map[string]float64{"slow_k": 80, "slow_d": 70}, indicator.Spec{Name: "stoch", Output: "slow_k"}, 80, true},
		{map[string]float64{"slow_k": 80}, indicator.Spec{Name: "stoch", Output: "slow_d"}, 0, false},
		{map[string]float64{}, indicator.Spec{Name: "rsi"}, 0, false},
	} {
		v, ok := pickOutput(c.vals, c.spec)
		if v != c.want || ok != c.ok {
			t.Errorf("%v %+v = %v %v, want %v %v", c.vals, c.spec, v, ok, c.want, c.ok)
		}
	}
}

func TestLastTradingDayAroundTheWeek(t *testing.T) {
	stock := market.SeriesMeta{Type: "Common Stock", Timezone: "America/New_York"}
	fx := market.SeriesMeta{Type: "Physical Currency", Timezone: "UTC"}
	ny := func(d, h int) time.Time {
		loc, _ := time.LoadLocation("America/New_York")
		return time.Date(2026, 12, d, h, 0, 0, 0, loc)
	}
	for _, c := range []struct {
		meta market.SeriesMeta
		now  time.Time
		want string
	}{
		{stock, ny(14, 10), "2026-12-11"}, // Monday morning: Friday's candle
		{stock, ny(14, 17), "2026-12-14"}, // Monday after the close
		{stock, ny(15, 15), "2026-12-14"}, // Tuesday before the close
		{stock, ny(13, 12), "2026-12-11"}, // Sunday
		{fx, ny(13, 12), "2026-12-12"},    // forex/crypto: every UTC day
		{market.SeriesMeta{Type: "Common Stock", Timezone: "Mars/Olympus"}, time.Date(2026, 12, 14, 17, 0, 0, 0, time.UTC), "2026-12-14"},
	} {
		if got := lastCloseDate(c.meta, c.now); got != c.want {
			t.Errorf("%s at %s: last close %s, want %s", c.meta.Type, c.now, got, c.want)
		}
	}
	if got := nextClose(stock, ny(11, 17)).UTC(); !got.Equal(time.Date(2026, 12, 14, 21, 0, 0, 0, time.UTC)) {
		t.Errorf("after Friday's close the next close is Monday 16:00 New York, got %s", got)
	}
	if got := nextClose(fx, ny(11, 17)).UTC(); !got.Equal(time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("forex next close = %s, want the next UTC midnight", got)
	}
}
