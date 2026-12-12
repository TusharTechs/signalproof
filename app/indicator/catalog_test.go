package indicator

import (
	"strings"
	"testing"
)

func TestValidateDailyAgainstTheCatalogue(t *testing.T) {
	ok := []Spec{
		{Name: "rsi", Interval: "1day", Params: map[string]string{"time_period": "14"}},
		{Name: "stoch", Interval: "1day", Output: "slow_d"},
		{Name: "bbands", Interval: "1day", Output: "lower_band", Params: map[string]string{"sd": "2", "ma_type": "SMA"}},
		{Name: "macd", Interval: "1day", Output: "macd_signal", Params: map[string]string{"fast_period": "12"}},
		{Name: "obv", Interval: "1day"},
	}
	for _, s := range ok {
		if err := ValidateDaily(s); err != nil {
			t.Errorf("%+v: %v", s, err)
		}
	}
	for _, c := range []struct {
		s    Spec
		want string
	}{
		{Spec{Name: "foobar", Interval: "1day"}, "not a Twelve Data indicator"},
		{Spec{Name: "rsii", Interval: "1day"}, `did you mean "rsi"`},
		{Spec{Name: "stoch", Interval: "1day", Output: "nope"}, "unknown output \"nope\", one of: slow_d, slow_k"},
		{Spec{Name: "rsi", Interval: "1day", Params: map[string]string{"period": "14"}}, "unknown parameter \"period\", supported: series_type, time_period"},
		{Spec{Name: "obv", Interval: "1day", Params: map[string]string{"time_period": "3"}}, "unknown parameter \"time_period\", supported: series_type"},
	} {
		err := ValidateDaily(c.s)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%+v = %v, want it to mention %q", c.s, err, c.want)
		}
	}
	if len(catalog) < 100 {
		t.Errorf("catalogue has %d indicators", len(catalog))
	}
}
