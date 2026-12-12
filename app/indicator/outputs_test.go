package indicator

import (
	"strings"
	"testing"
)

func TestEveryStreamOutputIsAcceptedAndOthersAreNot(t *testing.T) {
	outputs := map[string][]string{
		"sma": {"sma"}, "ema": {"ema"}, "rsi": {"rsi"}, "roc": {"roc"},
		"macd":   {"macd", "macd_signal", "macd_hist"},
		"bbands": {"upper_band", "middle_band", "lower_band"},
	}
	for name, outs := range outputs {
		for _, out := range append([]string{""}, outs...) { // "" is the default output
			if err := ValidateStream(Spec{Name: name, Interval: "1min", Output: out}); err != nil {
				t.Errorf("%s output %q: %v", name, out, err)
			}
		}
		// Names that look right but are not the API's (signal, upper, value) must be refused,
		// not silently read as the default output.
		for _, bad := range []string{"signal", "upper", "value", strings.ToUpper(outs[0])} {
			err := ValidateStream(Spec{Name: name, Interval: "1min", Output: bad})
			if err == nil || !strings.Contains(err.Error(), `unknown output "`+bad+`"`) {
				t.Errorf("%s output %q: err = %v, want unknown output", name, bad, err)
			}
		}
	}
}

func TestOutputsAreReadFromTheRightLine(t *testing.T) {
	up, _ := New(Spec{Name: "bbands", Interval: "1min", Params: map[string]string{"time_period": "3"}})
	for _, c := range []float64{1, 2, 3} {
		up.Update(c)
	}
	u, _ := up.Value("upper_band")
	m, _ := up.Value("middle_band")
	l, _ := up.Value("lower_band")
	d, _ := up.Value("")
	if !(u > m && m > l) || m != 2 || d != u {
		t.Errorf("bands = %v %v %v (default %v), want upper > middle = 2 > lower, default upper (as in daily rules)", u, m, l, d)
	}
}
