package condition

import (
	"strings"
	"testing"

	"signalproof/app/indicator"
)

type fakeEnv struct {
	price  float64
	has    bool
	inds   map[string]float64
	fields map[string]float64
}

func (e *fakeEnv) Price() (float64, bool) { return e.price, e.has }
func (e *fakeEnv) Indicator(s indicator.Spec) (float64, bool) {
	v, ok := e.inds[s.Name]
	return v, ok
}
func (e *fakeEnv) Field(p string) (float64, bool) {
	v, ok := e.fields[p]
	return v, ok
}

func mustParse(t *testing.T, js string) *Condition {
	t.Helper()
	c, err := Parse([]byte(js))
	if err != nil {
		t.Fatalf("parse %s: %v", js, err)
	}
	return c
}

func run(c *Condition, st *State, prices ...float64) []bool {
	var fired []bool
	for _, p := range prices {
		fired = append(fired, c.Evaluate(&fakeEnv{price: p, has: true}, st).Fired)
	}
	return fired
}

func eq(a, b []bool) bool { return fmtBools(a) == fmtBools(b) }

func fmtBools(b []bool) string {
	var s strings.Builder
	for _, x := range b {
		if x {
			s.WriteByte('1')
		} else {
			s.WriteByte('0')
		}
	}
	return s.String()
}

func TestLevelFiresOnceThenRearms(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"gt","right":{"value":10}}`)
	got := run(c, &State{}, 11, 12, 12, 9, 11, 11)
	want := []bool{true, false, false, false, true, false}
	if !eq(got, want) {
		t.Fatalf("got %s want %s", fmtBools(got), fmtBools(want))
	}
}

func TestCrossesNeedPreviousObservation(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`)
	// first tick above is not a crossing; equality counts as "not above" before crossing
	got := run(c, &State{}, 11, 9, 10, 10.5, 10.5, 9, 11)
	want := []bool{false, false, false, true, false, false, true}
	if !eq(got, want) {
		t.Fatalf("got %s want %s", fmtBools(got), fmtBools(want))
	}
}

func TestCrossesBelow(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"crosses_below","right":{"value":10}}`)
	got := run(c, &State{}, 10, 9.9, 9.8, 10, 9)
	want := []bool{false, true, false, false, true}
	if !eq(got, want) {
		t.Fatalf("got %s want %s", fmtBools(got), fmtBools(want))
	}
}

func TestAllAnyNestedNoShortCircuit(t *testing.T) {
	// The crossing branch must track state even when the first branch is false.
	c := mustParse(t, `{"any":[
		{"left":{"price":{}},"op":"lt","right":{"value":0}},
		{"all":[{"left":{"price":{}},"op":"crosses_above","right":{"value":5}},
		        {"left":{"price":{}},"op":"lt","right":{"value":100}}]}]}`)
	got := run(c, &State{}, 4, 6, 4, 6)
	want := []bool{false, true, false, true}
	if !eq(got, want) {
		t.Fatalf("got %s want %s", fmtBools(got), fmtBools(want))
	}
}

func TestUnknownValueIsFalseAndBreaksCrossing(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1min","time_period":3}}}`)
	st := &State{}
	e := &fakeEnv{price: 1, has: true, inds: map[string]float64{}}
	if c.Evaluate(e, st).Fired {
		t.Fatal("unknown indicator must be false")
	}
	e.inds["sma"] = 2
	c.Evaluate(e, st) // 1 <= 2: first known observation
	e.price = 3
	if !c.Evaluate(e, st).Fired {
		t.Fatal("expected crossing")
	}
}

func TestStateSurvivesRoundTrip(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"gt","right":{"value":10}}`)
	st := &State{}
	run(c, st, 11)
	restored := &State{Active: st.Active, Gen: st.Gen, Prev: st.Prev}
	if got := run(c, restored, 12); got[0] {
		t.Fatal("must not fire again after restore while still true")
	}
	if restored.Gen != 1 {
		t.Fatalf("gen = %d", restored.Gen)
	}
}

func TestModes(t *testing.T) {
	cases := map[string]Mode{
		`{"left":{"price":{}},"op":"gt","right":{"value":1}}`:                                                     ModeStream,
		`{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}`: ModeStream,
		`{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}`: ModeDaily,
		`{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}}`:                     ModeDaily,
		`{"left":{"indicator":{"name":"willr","interval":"1day"}},"op":"lt","right":{"value":-80}}`:               ModeDaily,
	}
	for js, want := range cases {
		if got := mustParse(t, js).Mode; got != want {
			t.Errorf("%s: mode %s want %s", js, got, want)
		}
	}
}

func TestValidationErrors(t *testing.T) {
	cases := map[string]string{
		`{"left":{"indicator":{"name":"rsi","interval":"13min","time_period":14}},"op":"lt","right":{"value":30}}`: "unsupported interval",
		`{"left":{"price":{}},"op":"between","right":{"value":1}}`:                                                 "unknown operator",
		`{"left":{"vibes":{}},"op":"gt","right":{"value":1}}`:                                                      "unknown operand",
		`{"left":{"price":{}},"op":"gt"}`:                                                                          `missing "right"`,
		`{"all":[]}`:                                                                                               "at least one",
		`{"left":{"indicator":{"name":"willr","interval":"5min"}},"op":"lt","right":{"value":1}}`:                  "not available on the stream",
		`{"all":[{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"lt","right":{"value":30}},{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}]}`: "mixes 1day",
		`{"left":{"indicator":{"name":"macd","interval":"5min","output":"nope"}},"op":"lt","right":{"value":1}}`:                                                                                  "unknown output",
		`{"left":{"value":"x"},"op":"gt","right":{"value":1}}`:                                                                                                                                    "must be a number",
		`{"left":{"field":"earnings"},"op":"gt","right":{"value":1}}`:                                                                                                                             "must start with an endpoint",
	}
	for js, want := range cases {
		_, err := Parse([]byte(js))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want error containing %q", js, err, want)
		}
	}
}

func TestNewsCondition(t *testing.T) {
	c, err := Parse([]byte(`{"news": {"contains": "Dividend"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Mode != ModeNews || !c.Root.News.Matches("Microsoft announces quarterly dividend") || c.Root.News.Matches("New CEO") {
		t.Fatalf("mode %s, filter wrong", c.Mode)
	}
	for _, bad := range []string{
		`{"all": [{"news": {}}]}`,
		`{"news": {}, "left": {"price": {}}}`,
		`{"news": {"title": "x"}}`,
		`{"news": "dividend"}`,
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Errorf("Parse(%s) succeeded, want error", bad)
		}
	}
}

func TestDailyIndicatorsAreCheckedAgainstTheAPICatalogue(t *testing.T) {
	for _, c := range []struct{ cond, want string }{
		{`{"left":{"indicator":{"name":"foobar","interval":"1day"}},"op":"gt","right":{"value":1}}`, "not a Twelve Data indicator"},
		{`{"all":[{"left":{"price":{}},"op":"gt","right":{"value":1}},{"left":{"indicator":{"name":"stoch","interval":"1day","output":"slow"}},"op":"gt","right":{"value":1}}]}`, "unknown output"},
	} {
		if _, err := Parse([]byte(c.cond)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want it to mention %q", c.cond, err, c.want)
		}
	}
	if _, err := Parse([]byte(`{"left":{"indicator":{"name":"willr","interval":"1day","time_period":14}},"op":"lt","right":{"value":-80}}`)); err != nil {
		t.Errorf("a catalogue indicator must be accepted: %v", err)
	}
}
