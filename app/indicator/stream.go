package indicator

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
)

// Indicator consumes closes of closed candles one at a time, in O(1) or O(period) per candle.
type Indicator interface {
	Update(close float64)
	// Value returns an output ("" = default). ok=false until enough candles are seen.
	Value(output string) (float64, bool)
	// Warmup is how many candles are needed before values converge with the API.
	Warmup() int
}

// streamFactories is the single place where stream indicators are registered.
var streamFactories = map[string]func(Spec) (Indicator, error){
	"sma":    newSMA,
	"ema":    newEMA,
	"rsi":    newRSI,
	"macd":   newMACD,
	"bbands": newBBands,
	"roc":    newROC,
}

// streamParams are the parameters each stream indicator understands, named as in the API.
var streamParams = map[string][]string{
	"sma":    {"time_period"},
	"ema":    {"time_period"},
	"rsi":    {"time_period"},
	"macd":   {"fast_period", "slow_period", "signal_period"},
	"bbands": {"time_period", "sd", "ma_type"},
	"roc":    {"time_period"},
}

// StreamNames lists indicators the engine computes on the stream.
func StreamNames() string {
	n := make([]string, 0, len(streamFactories))
	for k := range streamFactories {
		n = append(n, k)
	}
	sort.Strings(n)
	return strings.Join(n, ", ")
}

// New builds a stream indicator for spec.
func New(s Spec) (Indicator, error) {
	f, ok := streamFactories[s.Name]
	if !ok {
		return nil, fmt.Errorf("indicator %q is not available on the stream (%s), supported: %s; other API indicators work in daily rules with interval 1day", s.Name, s.Interval, StreamNames())
	}
	for k, v := range s.Params {
		if k == "series_type" && strings.EqualFold(v, "close") {
			continue
		}
		if !slices.Contains(streamParams[s.Name], k) {
			if k == "series_type" {
				return nil, fmt.Errorf("indicator %s: the stream computes on close prices, series_type %q is not supported", s.Name, v)
			}
			return nil, fmt.Errorf("indicator %s: unknown parameter %q, supported: %s", s.Name, k, strings.Join(streamParams[s.Name], ", "))
		}
	}
	ind, err := f(s)
	if err != nil {
		return nil, err
	}
	if s.Output != "" && !validOutput(ind, s.Output) {
		return nil, fmt.Errorf("indicator %s: unknown output %q", s.Name, s.Output)
	}
	return ind, nil
}

// ValidateStream checks that spec can be computed on the stream.
func ValidateStream(s Spec) error {
	_, err := New(s)
	return err
}

type outputLister interface{ outputs() []string }

func validOutput(ind Indicator, out string) bool {
	ol, ok := ind.(outputLister)
	if !ok {
		return false
	}
	for _, o := range ol.outputs() {
		if o == out {
			return true
		}
	}
	return false
}

// ring keeps the last n values with a running sum.
type ring struct {
	buf  []float64
	head int
	full bool
	sum  float64
}

func newRing(n int) *ring { return &ring{buf: make([]float64, n)} }

// push adds v and returns the value it evicted (and whether one was evicted).
func (r *ring) push(v float64) (float64, bool) {
	old, had := r.buf[r.head], r.full
	if had {
		r.sum -= old
	}
	r.buf[r.head] = v
	r.sum += v
	r.head++
	if r.head == len(r.buf) {
		r.head, r.full = 0, true
	}
	return old, had
}

// oldest returns the oldest value held.
func (r *ring) oldest() float64 {
	if r.full {
		return r.buf[r.head]
	}
	return r.buf[0]
}

// --- SMA ---

type sma struct {
	n int
	r *ring
}

func newSMA(s Spec) (Indicator, error) {
	n, err := s.period("time_period", 9)
	if err != nil {
		return nil, err
	}
	return &sma{n: n, r: newRing(n)}, nil
}

func (x *sma) Update(c float64)  { x.r.push(c) }
func (x *sma) Warmup() int       { return x.n }
func (x *sma) outputs() []string { return []string{"sma"} }
func (x *sma) Value(string) (float64, bool) {
	if !x.r.full {
		return 0, false
	}
	return x.r.sum / float64(x.n), true
}

// --- EMA (seeded with the SMA of the first n closes) ---

type ema struct {
	n     int
	k     float64
	seen  int
	sum   float64
	value float64
}

func newEMAn(n int) *ema { return &ema{n: n, k: 2 / float64(n+1)} }

func newEMA(s Spec) (Indicator, error) {
	n, err := s.period("time_period", 9)
	if err != nil {
		return nil, err
	}
	return newEMAn(n), nil
}

func (x *ema) Update(c float64) {
	x.seen++
	switch {
	case x.seen < x.n:
		x.sum += c
	case x.seen == x.n:
		x.sum += c
		x.value = x.sum / float64(x.n)
	default:
		x.value += (c - x.value) * x.k
	}
}
func (x *ema) ready() bool       { return x.seen >= x.n }
func (x *ema) Warmup() int       { return 10 * x.n }
func (x *ema) outputs() []string { return []string{"ema"} }
func (x *ema) Value(string) (float64, bool) {
	return x.value, x.ready()
}

// --- RSI (Wilder smoothing) ---

type rsi struct {
	n                int
	prev             float64
	seen             int // closes seen
	avgGain, avgLoss float64
}

func newRSI(s Spec) (Indicator, error) {
	n, err := s.period("time_period", 14)
	if err != nil {
		return nil, err
	}
	return &rsi{n: n}, nil
}

func (x *rsi) Update(c float64) {
	x.seen++
	if x.seen == 1 {
		x.prev = c
		return
	}
	ch := c - x.prev
	x.prev = c
	gain, loss := math.Max(ch, 0), math.Max(-ch, 0)
	changes := x.seen - 1
	if changes <= x.n {
		x.avgGain += gain / float64(x.n)
		x.avgLoss += loss / float64(x.n)
		return
	}
	nf := float64(x.n)
	x.avgGain = (x.avgGain*(nf-1) + gain) / nf
	x.avgLoss = (x.avgLoss*(nf-1) + loss) / nf
}
func (x *rsi) Warmup() int       { return 10 * x.n }
func (x *rsi) outputs() []string { return []string{"rsi"} }
func (x *rsi) Value(string) (float64, bool) {
	if x.seen-1 < x.n {
		return 0, false
	}
	if x.avgLoss == 0 {
		if x.avgGain == 0 {
			return 50, true
		}
		return 100, true
	}
	return 100 - 100/(1+x.avgGain/x.avgLoss), true
}

// --- MACD ---

type macd struct {
	fast, slow, signal *ema
	slowN              int
	line               float64
}

func newMACD(s Spec) (Indicator, error) {
	f, err := s.period("fast_period", 12)
	if err != nil {
		return nil, err
	}
	sl, err := s.period("slow_period", 26)
	if err != nil {
		return nil, err
	}
	sg, err := s.period("signal_period", 9)
	if err != nil {
		return nil, err
	}
	if f >= sl {
		return nil, fmt.Errorf("indicator macd: fast_period (%d) must be less than slow_period (%d)", f, sl)
	}
	return &macd{fast: newEMAn(f), slow: newEMAn(sl), signal: newEMAn(sg), slowN: sl}, nil
}

func (x *macd) Update(c float64) {
	x.fast.Update(c)
	x.slow.Update(c)
	if x.slow.ready() {
		x.line = x.fast.value - x.slow.value
		x.signal.Update(x.line)
	}
}
func (x *macd) Warmup() int       { return 10 * (x.slowN + x.signal.n) }
func (x *macd) outputs() []string { return []string{"macd", "macd_signal", "macd_hist"} }
func (x *macd) Value(out string) (float64, bool) {
	if !x.signal.ready() {
		return 0, false
	}
	switch out {
	case "", "macd":
		return x.line, true
	case "macd_signal":
		return x.signal.value, true
	case "macd_hist":
		return x.line - x.signal.value, true
	}
	return 0, false
}

// --- Bollinger bands (SMA middle, population standard deviation) ---

type bbands struct {
	n  int
	sd float64
	r  *ring
}

func newBBands(s Spec) (Indicator, error) {
	n, err := s.period("time_period", 20)
	if err != nil {
		return nil, err
	}
	sd, err := s.num("sd", 2)
	if err != nil {
		return nil, err
	}
	if mt, ok := s.Params["ma_type"]; ok && strings.ToUpper(mt) != "SMA" {
		return nil, fmt.Errorf("indicator bbands: only ma_type SMA is supported on the stream, got %q", mt)
	}
	return &bbands{n: n, sd: sd, r: newRing(n)}, nil
}

func (x *bbands) Update(c float64) { x.r.push(c) }
func (x *bbands) Warmup() int      { return x.n }
func (x *bbands) outputs() []string {
	return []string{"upper_band", "middle_band", "lower_band"}
}
func (x *bbands) Value(out string) (float64, bool) {
	if !x.r.full {
		return 0, false
	}
	mean := x.r.sum / float64(x.n)
	var v float64
	for _, c := range x.r.buf {
		v += (c - mean) * (c - mean)
	}
	std := math.Sqrt(v / float64(x.n))
	switch out {
	case "", "upper_band":
		return mean + x.sd*std, true
	case "middle_band":
		return mean, true
	case "lower_band":
		return mean - x.sd*std, true
	}
	return 0, false
}

// --- ROC: percentage change over time_period candles ---

type roc struct {
	n int
	r *ring // last n+1 closes
}

func newROC(s Spec) (Indicator, error) {
	n, err := s.period("time_period", 9)
	if err != nil {
		return nil, err
	}
	return &roc{n: n, r: newRing(n + 1)}, nil
}

func (x *roc) Update(c float64)  { x.r.push(c) }
func (x *roc) Warmup() int       { return x.n + 1 }
func (x *roc) outputs() []string { return []string{"roc"} }
func (x *roc) Value(string) (float64, bool) {
	if !x.r.full {
		return 0, false
	}
	old := x.r.oldest()
	if old == 0 {
		return 0, false
	}
	newest := x.r.buf[(x.r.head+len(x.r.buf)-1)%len(x.r.buf)]
	return (newest - old) / old * 100, true
}
