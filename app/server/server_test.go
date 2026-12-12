package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"signalproof/app/agent"
	"signalproof/app/alert"
	"signalproof/app/daily"
	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/news"
	"signalproof/app/rule"
	"signalproof/app/store"
	"signalproof/app/stream"
	"signalproof/web"
)

type noWarm struct{}

func (noWarm) TimeSeries(context.Context, string, string, int) ([]market.Candle, market.SeriesMeta, error) {
	return nil, market.SeriesMeta{}, errors.New("no warm-up in tests")
}

type noSubs struct{}

func (noSubs) Subscribe(...string)   {}
func (noSubs) Unsubscribe(...string) {}

// newAPI wires the real controllers, engine and SQLite store behind httptest.
func newAPI(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(newRouter(t))
	t.Cleanup(srv.Close)
	return srv
}

// newRouter is the production router with every controller, on a temporary database.
func newRouter(t *testing.T) *gin.Engine {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "api.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := stream.New(stream.NewRepository(db, journal.New(db)), noWarm{}, noSubs{}, log)
	if err := engine.Start(ctx); err != nil {
		t.Fatal(err)
	}
	rules := rule.NewService(rule.NewRepository(db))
	rules.Watch(engine)
	credits := market.NewCreditLimiter(610)
	credits.Budget("backtests", 183)
	client := market.NewClient("http://127.0.0.1:1", "", credits, log)
	jr := journal.New(db)
	alerts := alert.NewRepository(db)
	status := StatusSource{
		Engine: engine, Stream: market.NewStream("ws://127.0.0.1:1", "", func(market.Tick) {}, log),
		Daily: daily.NewWorker(daily.NewData(client, log), jr, time.Hour, log), News: news.NewWorker(client, jr, time.Hour, log),
		Credits: credits, Alerts: alerts.Count, Started: time.Now(),
	}
	backtester := daily.NewBacktester(daily.NewData(client, log), nil)
	return New(log, status,
		rule.NewController(rules, log),
		alert.NewController(alerts, log),
		stream.NewController(engine, "", log),
		daily.NewController(backtester, rules, log),
		agent.New(rules, alerts, backtester, status.Snapshot, log),
	)
}

// TestOpenAPIDescribesEveryRoute keeps /openapi.json honest for agents: every route the
// server answers is described, and everything described is a route.
func TestOpenAPIDescribesEveryRoute(t *testing.T) {
	var spec struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(web.OpenAPI, &spec); err != nil {
		t.Fatal(err)
	}
	undocumented := map[string]bool{"GET /": true, "GET /openapi.json": true} // the UI and the description itself
	served := map[string]bool{}
	for _, r := range newRouter(t).Routes() {
		path := regexp.MustCompile(`:(\w+)`).ReplaceAllString(r.Path, "{$1}")
		k := r.Method + " " + path
		served[k] = true
		if undocumented[k] {
			continue
		}
		if _, ok := spec.Paths[path][strings.ToLower(r.Method)]; !ok {
			t.Errorf("%s is served but not described in openapi.json", k)
		}
	}
	for path, ops := range spec.Paths {
		for method := range ops {
			if method == "parameters" || method == "summary" || method == "description" || method == "servers" {
				continue // shared path fields, not operations
			}
			if k := strings.ToUpper(method) + " " + path; !served[k] {
				t.Errorf("%s is described in openapi.json but not served", k)
			}
		}
	}
}

func call(t *testing.T, srv *httptest.Server, method, path, body string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("%s %s: response is not a JSON object: %v", method, path, err)
	}
	return resp.StatusCode, out
}

func TestAPIEndToEnd(t *testing.T) {
	srv := newAPI(t)

	code, body := call(t, srv, "POST", "/users/u1/rules",
		`{"name":"breakout","symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}`)
	if code != http.StatusCreated || body["mode"] != "stream" {
		t.Fatalf("create = %d %v", code, body)
	}
	id, _ := body["rule_id"].(string)

	code, body = call(t, srv, "GET", "/users/u1/rules", "")
	if rs, _ := body["rules"].([]any); code != http.StatusOK || len(rs) != 1 {
		t.Fatalf("list = %d %v", code, body)
	}

	code, body = call(t, srv, "POST", "/eval/ticks", `{"ticks":[
		{"symbol":"EVAL:A","price":1.0849,"timestamp":"2026-12-12T15:00:00.100Z"},
		{"symbol":"EVAL:A","price":1.0852,"timestamp":"2026-12-12T15:00:00.480Z"}]}`)
	if code != http.StatusOK || body["accepted"] != float64(2) {
		t.Fatalf("eval = %d %v", code, body)
	}

	code, body = call(t, srv, "GET", "/users/u1/alerts?since=2026-01-01T00:00:00Z", "")
	as, _ := body["alerts"].([]any)
	if code != http.StatusOK || len(as) != 1 {
		t.Fatalf("alerts = %d %v", code, body)
	}
	a := as[0].(map[string]any)
	for _, k := range []string{"alert_id", "rule_id", "symbol", "triggered_at", "detected_at", "values"} {
		if _, ok := a[k]; !ok {
			t.Errorf("alert lacks %q: %v", k, a)
		}
	}
	if a["triggered_at"] != "2026-12-12T15:00:00.480Z" || a["rule_id"] != id {
		t.Errorf("alert = %v, want the firing tick's timestamp and the rule id", a)
	}
	if _, body = call(t, srv, "GET", "/users/u2/alerts", ""); len(body["alerts"].([]any)) != 0 {
		t.Errorf("another user sees alerts: %v", body)
	}

	if code, _ = call(t, srv, "DELETE", "/users/u1/rules/"+id, ""); code != http.StatusOK {
		t.Errorf("delete = %d", code)
	}
	if code, _ = call(t, srv, "DELETE", "/users/u1/rules/"+id, ""); code != http.StatusNotFound {
		t.Errorf("second delete = %d, want 404", code)
	}
}

func TestAPIErrorsAreJSONWithAReason(t *testing.T) {
	srv := newAPI(t)
	for _, c := range []struct {
		method, path, body, want string
		code                     int
	}{
		{"POST", "/users/u1/rules", `{"symbols":[],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`, "symbols", 400},
		{"POST", "/users/u1/rules", `{"symbols":["AAPL"],"condition":{"left":{"price":{}},"op":"above","right":{"value":1}}}`, "op", 400},
		{"POST", "/users/u1/rules", `{"symbols":["AAPL"],"condition":{"all":[]}}`, "all", 400},
		{"POST", "/users/u1/rules", `{"symbols":["AAPL"],"condition":`, "JSON", 400},
		{"POST", "/eval/ticks", `{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:01Z"},{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, "before the previous tick", 400},
		{"GET", "/users/u1/alerts?since=yesterday", "", "since", 400},
		{"GET", "/users/u1/rules/r_missing", "", "not found", 404},
		{"GET", "/nope", "", "no route", 404},
	} {
		code, body := call(t, srv, c.method, c.path, c.body)
		msg, _ := body["error"].(string)
		if code != c.code || !strings.Contains(strings.ToLower(msg), strings.ToLower(c.want)) {
			t.Errorf("%s %s = %d %q, want %d mentioning %q", c.method, c.path, code, msg, c.code, c.want)
		}
	}
}

func TestStatusReportsEveryPart(t *testing.T) {
	srv := newAPI(t)
	call(t, srv, "POST", "/users/u1/rules", `{"symbols":["EVAL:S"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`)
	call(t, srv, "POST", "/eval/ticks", `{"ticks":[{"symbol":"EVAL:S","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`)
	code, st := call(t, srv, "GET", "/status", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d", code)
	}
	for _, k := range []string{"uptime_s", "stream", "engine", "daily", "news", "credits", "alerts", "quotes"} {
		if _, ok := st[k]; !ok {
			t.Errorf("/status lacks %q", k)
		}
	}
	eng := st["engine"].(map[string]any)
	if eng["eval_ticks"] != float64(1) || eng["alerts_fired"] != float64(1) || st["alerts"] != float64(1) {
		t.Errorf("engine counters = %v, alerts = %v", eng, st["alerts"])
	}
	budgets := st["credits"].(map[string]any)["budgets"].([]any)
	if len(budgets) != 1 || budgets[0].(map[string]any)["name"] != "backtests" {
		t.Errorf("budgets = %v", budgets)
	}
	if code, body := call(t, srv, "GET", "/healthz", ""); code != http.StatusOK || body["status"] != "ok" {
		t.Errorf("healthz = %d %v", code, body)
	}
}
