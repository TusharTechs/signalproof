package indicator

import (
	"encoding/json"
	"math"
	"testing"
)

func spec(t *testing.T, js string) Spec {
	t.Helper()
	s, err := ParseSpec(json.RawMessage(js))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func feed(t *testing.T, js string, closes []float64) Indicator {
	t.Helper()
	ind, err := New(spec(t, js))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range closes {
		ind.Update(c)
	}
	return ind
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9*math.Max(1, math.Abs(b)) }

var closes = []float64{44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.10, 45.42, 45.84, 46.08, 45.89, 46.03, 45.61, 46.28, 46.28, 46.00, 46.03, 46.41, 46.22, 45.64}

// reference implementations, written plainly over the whole series
func refSMA(c []float64, n int) float64 {
	s := 0.0
	for _, v := range c[len(c)-n:] {
		s += v
	}
	return s / float64(n)
}

func refEMA(c []float64, n int) float64 {
	e := refSMA(c[:n], n)
	k := 2 / float64(n+1)
	for _, v := range c[n:] {
		e = v*k + e*(1-k)
	}
	return e
}

func refRSI(c []float64, n int) float64 {
	var g, l float64
	for i := 1; i <= n; i++ {
		d := c[i] - c[i-1]
		g += math.Max(d, 0)
		l += math.Max(-d, 0)
	}
	g, l = g/float64(n), l/float64(n)
	for i := n + 1; i < len(c); i++ {
		d := c[i] - c[i-1]
		g = (g*float64(n-1) + math.Max(d, 0)) / float64(n)
		l = (l*float64(n-1) + math.Max(-d, 0)) / float64(n)
	}
	return 100 - 100/(1+g/l)
}

func TestSMAEMARSIAgainstReference(t *testing.T) {
	if v, _ := feed(t, `{"name":"sma","interval":"1min","time_period":5}`, closes).Value(""); !near(v, refSMA(closes, 5)) {
		t.Errorf("sma %v want %v", v, refSMA(closes, 5))
	}
	if v, _ := feed(t, `{"name":"ema","interval":"1min","time_period":5}`, closes).Value(""); !near(v, refEMA(closes, 5)) {
		t.Errorf("ema %v want %v", v, refEMA(closes, 5))
	}
	if v, _ := feed(t, `{"name":"rsi","interval":"1min","time_period":14}`, closes).Value(""); !near(v, refRSI(closes, 14)) {
		t.Errorf("rsi %v want %v", v, refRSI(closes, 14))
	}
}

func TestRSIClassicValue(t *testing.T) {
	// Wilder's textbook series: the first RSI(14) after 15 closes is 70.46 (70.53 in
	// texts that round the averages to 4 decimals first).
	ind := feed(t, `{"name":"rsi","interval":"1min","time_period":14}`, closes[:15])
	v, ok := ind.Value("")
	if !ok || math.Abs(v-70.464) > 0.001 {
		t.Fatalf("rsi = %v ok=%v", v, ok)
	}
}

func TestNotReadyUntilEnoughCandles(t *testing.T) {
	ind := feed(t, `{"name":"sma","interval":"1min","time_period":5}`, closes[:4])
	if _, ok := ind.Value(""); ok {
		t.Fatal("sma(5) with 4 closes must not be ready")
	}
}

func TestROCAndBBandsAndMACD(t *testing.T) {
	roc, _ := feed(t, `{"name":"roc","interval":"1min","time_period":3}`, closes).Value("")
	n := len(closes)
	if want := (closes[n-1] - closes[n-4]) / closes[n-4] * 100; !near(roc, want) {
		t.Errorf("roc %v want %v", roc, want)
	}
	bb := feed(t, `{"name":"bbands","interval":"1min","time_period":5,"sd":2}`, closes)
	mid, _ := bb.Value("middle_band")
	up, _ := bb.Value("upper_band")
	lo, _ := bb.Value("lower_band")
	if !near(mid, refSMA(closes, 5)) || !near(up-mid, mid-lo) || up <= mid {
		t.Errorf("bbands %v %v %v", up, mid, lo)
	}
	m := feed(t, `{"name":"macd","interval":"1min","fast_period":3,"slow_period":6,"signal_period":3}`, closes)
	line, ok1 := m.Value("macd")
	sig, ok2 := m.Value("macd_signal")
	hist, ok3 := m.Value("macd_hist")
	if !ok1 || !ok2 || !ok3 || !near(hist, line-sig) {
		t.Errorf("macd %v %v %v", line, sig, hist)
	}
	if want := refEMA(closes, 3) - refEMA(closes, 6); !near(line, want) {
		t.Errorf("macd line %v want %v", line, want)
	}
}
