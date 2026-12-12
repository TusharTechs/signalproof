package agent

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"signalproof/app/alert"
	"signalproof/app/daily"
	"signalproof/app/rule"
	"signalproof/app/store"
)

func newMCP(t *testing.T) (*httptest.Server, *Server) {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "mcp.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := New(rule.NewService(rule.NewRepository(db)), alert.NewRepository(db), daily.NewBacktester(daily.NewData(nil, log), nil),
		func(context.Context) any { return map[string]any{"ok": true} }, log)
	gin.SetMode(gin.TestMode)
	r := gin.New()
	s.Register(r)
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	return srv, s
}

func rpc(t *testing.T, srv *httptest.Server, body string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest("POST", srv.URL+"/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("User-Agent", "claude-code/2.1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return resp.StatusCode, out
}

func result(t *testing.T, m map[string]any) map[string]any {
	t.Helper()
	r, ok := m["result"].(map[string]any)
	if !ok {
		t.Fatalf("no result in %v", m)
	}
	return r
}

func TestMCPHandshakeAndTools(t *testing.T) {
	srv, _ := newMCP(t)
	_, init := rpc(t, srv, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`)
	r := result(t, init)
	if r["protocolVersion"] != "2025-06-18" || r["serverInfo"].(map[string]any)["name"] != "signalproof" || !strings.Contains(r["instructions"].(string), "crosses_above") {
		t.Fatalf("initialize = %v", r)
	}
	if code, _ := rpc(t, srv, `{"jsonrpc":"2.0","method":"notifications/initialized"}`); code != http.StatusAccepted {
		t.Errorf("notification = %d, want 202", code)
	}
	_, list := rpc(t, srv, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	var names []string
	for _, x := range result(t, list)["tools"].([]any) {
		tl := x.(map[string]any)
		if tl["inputSchema"].(map[string]any)["type"] != "object" || tl["description"] == "" {
			t.Errorf("tool %v lacks a schema or description", tl["name"])
		}
		names = append(names, tl["name"].(string))
	}
	if strings.Join(names, ",") != "create_alert_rule,backtest_rule,list_rules,delete_rule,get_alerts,engine_status" {
		t.Errorf("tools = %v", names)
	}
	_, unknown := rpc(t, srv, `{"jsonrpc":"2.0","id":3,"method":"sampling/createMessage"}`)
	if e, _ := unknown["error"].(map[string]any); e == nil || e["code"] != float64(errMethodNotFound) {
		t.Errorf("unknown method = %v", unknown)
	}
	if code, bad := rpc(t, srv, `{not json`); code != http.StatusBadRequest || bad["error"] == nil {
		t.Errorf("bad JSON = %d %v", code, bad)
	}
}

func TestMCPToolsDriveTheEngine(t *testing.T) {
	srv, s := newMCP(t)
	_, created := rpc(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"create_alert_rule","arguments":{
		"user_id":"agent-user","name":"EUR/USD breakout","symbols":["EUR/USD"],
		"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}}}`)
	cr := result(t, created)
	sc, _ := cr["structuredContent"].(map[string]any)
	if cr["isError"] == true || sc["mode"] != "stream" || sc["rule_id"] == "" {
		t.Fatalf("create = %v", cr)
	}

	_, bad := rpc(t, srv, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"create_alert_rule","arguments":{
		"user_id":"agent-user","symbols":["EUR/USD"],"condition":{"all":[{"left":{"price":{}},"op":"above","right":{"value":1}}]}}}}`)
	br := result(t, bad)
	text := br["content"].([]any)[0].(map[string]any)["text"].(string)
	if br["isError"] != true || !strings.Contains(text, "condition.all[0].op") {
		t.Errorf("an invalid rule must come back as a tool error naming the path, got %v", br)
	}

	_, listed := rpc(t, srv, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_rules","arguments":{"user_id":"agent-user"}}}`)
	if rs := result(t, listed)["structuredContent"].(map[string]any)["rules"].([]any); len(rs) != 1 {
		t.Errorf("list = %v", rs)
	}
	_, bt := rpc(t, srv, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"backtest_rule","arguments":{"user_id":"agent-user","symbols":["EUR/USD"],
		"condition":{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}}}}`)
	if r := result(t, bt); r["isError"] != true || !strings.Contains(r["content"].([]any)[0].(map[string]any)["text"].(string), "1day") {
		t.Errorf("backtest of an intraday rule must explain why not: %v", r)
	}
	_, del := rpc(t, srv, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"delete_rule","arguments":{"user_id":"agent-user","rule_id":"r_nope"}}}`)
	if r := result(t, del); r["isError"] != true {
		t.Errorf("deleting an unknown rule = %v", r)
	}
	_, alerts := rpc(t, srv, `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"get_alerts","arguments":{"user_id":"agent-user","since":"2026-12-12T00:00:00Z"}}}`)
	if r := result(t, alerts); r["isError"] == true {
		t.Errorf("get_alerts = %v", r)
	}

	act := s.Activity()
	if len(act) != 6 || act[len(act)-1].Tool != "create_alert_rule" || act[0].Client != "Claude" || act[len(act)-1].Summary != `created "EUR/USD breakout" on EUR/USD` {
		t.Errorf("activity = %+v", act)
	}
}

func TestLLMsTxtUsesTheRequestHost(t *testing.T) {
	srv, _ := newMCP(t)
	resp, err := http.Get(srv.URL + "/llms.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(b), "claude mcp add --transport http signalproof "+srv.URL+"/mcp") {
		t.Errorf("llms.txt does not tell an agent how to connect:\n%s", b)
	}
}
