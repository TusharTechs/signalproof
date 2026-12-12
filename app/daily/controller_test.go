package daily

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"signalproof/app/indicator"
	"signalproof/app/market"
	"signalproof/app/rule"
)

type rulesByID map[string]rule.Rule

func (m rulesByID) Get(_ context.Context, userID, ruleID string) (rule.Rule, error) {
	r, ok := m[ruleID]
	if !ok || r.UserID != userID {
		return rule.Rule{}, rule.ErrNotFound
	}
	return r, nil
}

// downSource is the API being unreachable for one symbol.
type downSource struct{ *fixtureSource }

func (d downSource) TimeSeries(ctx context.Context, s, iv string, n int) ([]market.Candle, market.SeriesMeta, error) {
	switch s {
	case "DOWN":
		return nil, market.SeriesMeta{}, errors.New("connection reset by peer")
	case "NOPE":
		return nil, market.SeriesMeta{}, fmt.Errorf("time_series NOPE: %w: **symbol** or **figi** parameter is missing or invalid", market.ErrNotFound)
	}
	return d.fixtureSource.TimeSeries(ctx, s, iv, n)
}

func (d downSource) Indicator(ctx context.Context, s string, spec indicator.Spec, n int) ([]market.Point, error) {
	return d.fixtureSource.Indicator(ctx, s, spec, n)
}

func backtestAPI(t *testing.T) (*gin.Engine, rulesByID) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	data := NewData(downSource{loadFixture(t)}, log)
	data.now = func() time.Time { return time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC) }
	rules := rulesByID{}
	add := func(id, cond string, symbols ...string) {
		raw, _ := json.Marshal(map[string]any{"symbols": symbols, "condition": json.RawMessage(cond)})
		var req rule.CreateRequest
		_ = json.Unmarshal(raw, &req)
		r, err := rule.Validate("u1", req)
		if err != nil {
			t.Fatal(err)
		}
		r.ID = id
		rules[id] = r
	}
	add("r_sma", `{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`, "AAPL")
	add("r_intraday", `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}`, "AAPL")
	add("r_news", `{"news":{}}`, "AAPL")
	add("r_down", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, "DOWN")
	add("r_nope", `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, "NOPE")
	gin.SetMode(gin.TestMode)
	r := gin.New()
	NewController(NewBacktester(data, nil), rules, log).Register(r)
	return r, rules
}

func do(t *testing.T, h http.Handler, method, path, body string) (int, map[string]any) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s %s: not JSON: %s", method, path, w.Body.String())
	}
	return w.Code, out
}

func TestBacktestEndpoint(t *testing.T) {
	api, _ := backtestAPI(t)

	code, body := do(t, api, "GET", "/users/u1/rules/r_sma/backtest?days=30", "")
	if code != http.StatusOK {
		t.Fatalf("backtest = %d %v", code, body)
	}
	as, _ := body["alerts"].([]any)
	if len(as) == 0 {
		t.Fatalf("no alerts: %v", body)
	}
	for _, x := range as {
		a := x.(map[string]any)
		if _, err := time.Parse(time.DateOnly, a["triggered_at"].(string)); err != nil || a["symbol"] != "AAPL" || a["values"] == nil {
			t.Errorf("alert %v: want symbol, triggered_at as the candle's date, values", a)
		}
	}

	// The unsaved preview of the same rule gives the same answer.
	code, prev := do(t, api, "POST", "/users/u1/backtest?days=30",
		`{"symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}}`)
	if code != http.StatusOK || len(prev["alerts"].([]any)) != len(as) {
		t.Errorf("preview = %d with %v alerts, want the stored rule's %d", code, prev["alerts"], len(as))
	}
}

func TestBacktestErrorsSayWhatToFix(t *testing.T) {
	api, _ := backtestAPI(t)
	for _, c := range []struct {
		method, path, body string
		code               int
		want               string
	}{
		{"GET", "/users/u1/rules/r_sma/backtest?days=0", "", 400, "days"},
		{"GET", "/users/u1/rules/r_sma/backtest?days=many", "", 400, "days"},
		{"GET", "/users/u1/rules/r_missing/backtest", "", 404, "not found"},
		{"GET", "/users/u2/rules/r_sma/backtest", "", 404, "not found"},
		{"GET", "/users/u1/rules/r_intraday/backtest", "", 400, "1day"},
		{"GET", "/users/u1/rules/r_news/backtest", "", 400, "news"},
		{"GET", "/users/u1/rules/r_down/backtest", "", 502, "market data unavailable"},
		{"GET", "/users/u1/rules/r_nope/backtest", "", 400, "check the symbol"},
		{"POST", "/users/u1/backtest", `{"symbols":["AAPL"]}`, 400, "condition"},
	} {
		code, body := do(t, api, c.method, c.path, c.body)
		msg, _ := body["error"].(string)
		if code != c.code || !strings.Contains(msg, c.want) {
			t.Errorf("%s %s = %d %q, want %d mentioning %q", c.method, c.path, code, msg, c.code, c.want)
		}
	}
}
