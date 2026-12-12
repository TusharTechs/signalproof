package indicator

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestParseSpecErrorsSayWhatToFix(t *testing.T) {
	for in, want := range map[string]string{
		`"rsi"`:                                          `must be an object`,
		`{"interval":"5min"}`:                            `"name" is required`,
		`{"name":"rs i","interval":"5min"}`:              `invalid name`,
		`{"name":"rsi"}`:                                 `"interval" is required, one of: 1min, 5min`,
		`{"name":"rsi","interval":"3min"}`:               `unsupported interval "3min"`,
		`{"name":"macd","interval":"5min","output":7}`:   `"output" must be a string`,
		`{"name":"rsi","interval":"5min","period":[14]}`: `parameter "period" must be a number`,
	} {
		_, err := ParseSpec(json.RawMessage(in))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseSpec(%s) = %v, want an error mentioning %q", in, err, want)
		}
	}
}

func TestSpecIdentityIgnoresParameterOrderButNotOutput(t *testing.T) {
	a, _ := ParseSpec(json.RawMessage(`{"name":"MACD","interval":"5min","fast_period":12,"slow_period":26,"output":"macd_signal"}`))
	b, _ := ParseSpec(json.RawMessage(`{"slow_period":26,"interval":"5min","name":"macd","fast_period":12}`))
	if a.SeriesKey() != b.SeriesKey() {
		t.Errorf("one computed series must be shared: %q vs %q", a.SeriesKey(), b.SeriesKey())
	}
	if a.Key() == b.Key() {
		t.Errorf("different outputs must be different operands")
	}
	if got := a.Label(); got != "macd(5min,fast_period=12,slow_period=26).macd_signal" {
		t.Errorf("label = %s", got)
	}
	round, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	back, err := ParseSpec(round)
	if err != nil || back.Key() != a.Key() {
		t.Errorf("spec does not survive a JSON round trip: %s -> %v %v", round, back, err)
	}
}

func TestStreamValidation(t *testing.T) {
	for in, want := range map[string]string{
		`{"name":"adx","interval":"5min"}`:                          "not available on the stream",
		`{"name":"macd","interval":"5min","output":"signal"}`:       `unknown output "signal"`,
		`{"name":"rsi","interval":"5min","period":14}`:              `unknown parameter "period"`,
		`{"name":"sma","interval":"5min","series_type":"open"}`:     "close prices",
		`{"name":"bbands","interval":"5min","ma_type":"EMA"}`:       "",
		`{"name":"rsi","interval":"5min","time_period":"fourteen"}`: "must be a number",
	} {
		s, err := ParseSpec(json.RawMessage(in))
		if err != nil {
			t.Fatal(err)
		}
		err = ValidateStream(s)
		if want == "" {
			if err == nil {
				t.Errorf("%s: bbands on the stream supports only ma_type SMA", in)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ValidateStream(%s) = %v, want an error mentioning %q", in, err, want)
		}
	}
	ok, _ := ParseSpec(json.RawMessage(`{"name":"sma","interval":"1min","time_period":20,"series_type":"close"}`))
	if err := ValidateStream(ok); err != nil {
		t.Errorf("series_type close is what the stream computes: %v", err)
	}
}
