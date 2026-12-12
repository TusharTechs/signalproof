package indicator

import (
	"strings"
	"testing"
)

// readyAfter is the number of closes after which Value first reports ok.
func readyAfter(t *testing.T, js string, out string) int {
	t.Helper()
	ind, err := New(spec(t, js))
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 500; i++ {
		ind.Update(100 + float64(i%7))
		if _, ok := ind.Value(out); ok {
			return i
		}
	}
	return -1
}

func TestEachIndicatorIsReadyAfterExactlyItsPeriod(t *testing.T) {
	for _, c := range []struct {
		js, out string
		want    int
	}{
		{`{"name":"sma","interval":"1min","time_period":5}`, "", 5},
		{`{"name":"ema","interval":"1min","time_period":5}`, "", 5},
		{`{"name":"rsi","interval":"1min","time_period":14}`, "", 15}, // 14 changes need 15 closes
		{`{"name":"roc","interval":"1min","time_period":3}`, "", 4},   // compares with the close 3 candles ago
		{`{"name":"bbands","interval":"1min","time_period":20}`, "lower_band", 20},
		// macd reports its three lines together, once the signal exists: slow + signal - 1
		{`{"name":"macd","interval":"1min","fast_period":3,"slow_period":6,"signal_period":3}`, "macd", 8},
		{`{"name":"macd","interval":"1min","fast_period":3,"slow_period":6,"signal_period":3}`, "macd_signal", 8},
		{`{"name":"macd","interval":"1min","fast_period":3,"slow_period":6,"signal_period":3}`, "macd_hist", 8},
	} {
		if got := readyAfter(t, c.js, c.out); got != c.want {
			t.Errorf("%s %s: ready after %d closes, want %d", c.js, c.out, got, c.want)
		}
	}
}

func TestWarmupCoversEveryIndicatorsConvergence(t *testing.T) {
	// Warm-up asks /time_series for enough candles: never fewer than the candles needed to be ready.
	for _, js := range []string{
		`{"name":"sma","interval":"1min","time_period":50}`,
		`{"name":"ema","interval":"1min","time_period":50}`,
		`{"name":"rsi","interval":"1min","time_period":14}`,
		`{"name":"roc","interval":"1min","time_period":10}`,
		`{"name":"bbands","interval":"1min","time_period":20}`,
		`{"name":"macd","interval":"1min"}`,
	} {
		ind, err := New(spec(t, js))
		if err != nil {
			t.Fatal(err)
		}
		if w, r := ind.Warmup(), readyAfter(t, js, ""); w < r {
			t.Errorf("%s: warm-up %d candles, but needs %d to be ready", js, w, r)
		}
	}
}

func TestDefaultsMatchTheAPI(t *testing.T) {
	// The API's defaults: sma/ema 9, rsi 14, macd 12/26/9, bbands 20 and 2 sd.
	for _, c := range []struct {
		js   string
		want int
	}{
		{`{"name":"sma","interval":"1min"}`, 9},
		{`{"name":"ema","interval":"1min"}`, 9},
		{`{"name":"rsi","interval":"1min"}`, 15},
		{`{"name":"macd","interval":"1min"}`, 34},
		{`{"name":"bbands","interval":"1min"}`, 20},
	} {
		if got := readyAfter(t, c.js, ""); got != c.want {
			t.Errorf("%s: ready after %d, want %d (API defaults)", c.js, got, c.want)
		}
	}
}

func TestRSIOnOneWayMarkets(t *testing.T) {
	up := feed(t, `{"name":"rsi","interval":"1min","time_period":3}`, []float64{1, 2, 3, 4, 5})
	if v, _ := up.Value(""); v != 100 {
		t.Errorf("rsi of a rising series = %v, want 100", v)
	}
	down := feed(t, `{"name":"rsi","interval":"1min","time_period":3}`, []float64{5, 4, 3, 2, 1})
	if v, _ := down.Value(""); v != 0 {
		t.Errorf("rsi of a falling series = %v, want 0", v)
	}
	flat := feed(t, `{"name":"rsi","interval":"1min","time_period":3}`, []float64{2, 2, 2, 2, 2})
	if v, _ := flat.Value(""); v != 50 {
		t.Errorf("rsi of a flat series = %v, want 50", v)
	}
}

func TestBandsCollapseOnAFlatSeries(t *testing.T) {
	bb := feed(t, `{"name":"bbands","interval":"1min","time_period":4,"sd":2}`, []float64{5, 5, 5, 5})
	for _, out := range []string{"upper_band", "middle_band", "lower_band"} {
		if v, ok := bb.Value(out); !ok || v != 5 {
			t.Errorf("%s = %v ok=%v, want 5", out, v, ok)
		}
	}
	if _, ok := bb.Value("width"); ok {
		t.Error("an unknown output has no value")
	}
}

func TestROCOfZeroBaseHasNoValue(t *testing.T) {
	r := feed(t, `{"name":"roc","interval":"1min","time_period":2}`, []float64{0, 1, 2})
	if v, ok := r.Value(""); ok {
		t.Errorf("roc against a zero close = %v, want no value instead of infinity", v)
	}
}

func TestSlidingWindowForgetsOldCloses(t *testing.T) {
	s := feed(t, `{"name":"sma","interval":"1min","time_period":3}`, []float64{100, 100, 100, 1, 2, 3})
	if v, _ := s.Value(""); v != 2 {
		t.Errorf("sma(3) = %v, want 2 from the last three closes only", v)
	}
}

func TestStreamParametersAreChecked(t *testing.T) {
	for _, c := range []struct{ js, want string }{
		{`{"name":"macd","interval":"1min","fast_period":26,"slow_period":12}`, "must be less than"},
		{`{"name":"bbands","interval":"1min","ma_type":"EMA"}`, "only ma_type SMA"},
		{`{"name":"sma","interval":"1min","time_period":0}`, "time_period"},
		{`{"name":"sma","interval":"1min","time_period":2.5}`, "time_period"},
		{`{"name":"rsi","interval":"1min","series_type":"high"}`, "close prices"},
		{`{"name":"macd","interval":"1min","output":"signal"}`, "unknown output"},
		{`{"name":"stoch","interval":"1min"}`, "not available on the stream"},
	} {
		_, err := New(spec(t, c.js))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want it to mention %q", c.js, err, c.want)
		}
	}
	if _, err := New(spec(t, `{"name":"rsi","interval":"1min","series_type":"close"}`)); err != nil {
		t.Errorf("series_type close is what the stream computes on: %v", err)
	}
}
