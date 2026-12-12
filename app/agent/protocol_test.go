package agent

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func raw(t *testing.T, srv *httptest.Server, method, body string) (int, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, srv.URL+"/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func TestMCPBatchesAndNotifications(t *testing.T) {
	srv, _ := newMCP(t)
	code, b := raw(t, srv, "POST", `[
		{"jsonrpc":"2.0","id":1,"method":"ping"},
		{"jsonrpc":"2.0","method":"notifications/initialized"},
		{"jsonrpc":"2.0","id":"two","method":"tools/list"}]`)
	var out []map[string]any
	if err := json.Unmarshal(b, &out); err != nil || code != 200 {
		t.Fatalf("%d %s", code, b)
	}
	if len(out) != 2 || out[0]["id"] != 1.0 || out[1]["id"] != "two" {
		t.Fatalf("batch answers = %v, want one per request (none for the notification), ids kept", out)
	}
	if code, b := raw(t, srv, "POST", `[{"jsonrpc":"2.0","method":"notifications/initialized"}]`); code != http.StatusAccepted || len(b) != 0 {
		t.Errorf("a batch of notifications = %d %q, want 202 with no body", code, b)
	}
	if code, _ := raw(t, srv, "POST", `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{}}`); code != http.StatusAccepted {
		t.Errorf("notification = %d, want 202", code)
	}
}

func TestMCPProtocolErrors(t *testing.T) {
	srv, _ := newMCP(t)
	for _, c := range []struct {
		body string
		code float64
		want string
	}{
		{`{"jsonrpc":"2.0","id":1,"method":"sampling/createMessage"}`, -32601, "not supported"},
		{`{"jsonrpc":"1.0","id":1,"method":"ping"}`, -32600, `"jsonrpc": "2.0"`},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}`, -32602, `"name"`},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"rm_rf"}}`, -32602, `unknown tool "rm_rf"`},
	} {
		code, m := rpc(t, srv, c.body)
		e, _ := m["error"].(map[string]any)
		if code != 200 || e == nil || e["code"] != c.code || !strings.Contains(e["message"].(string), c.want) {
			t.Errorf("%s = %d %v, want error %v mentioning %q", c.body, code, m, c.code, c.want)
		}
	}
	if code, b := raw(t, srv, "POST", `{"jsonrpc":`); code != 400 || !strings.Contains(string(b), "-32700") {
		t.Errorf("malformed = %d %s, want a parse error", code, b)
	}
	if code, b := raw(t, srv, "POST", `[{"jsonrpc":`); code != 400 || !strings.Contains(string(b), "-32700") {
		t.Errorf("malformed batch = %d %s", code, b)
	}
	for _, m := range []string{"resources/list", "prompts/list"} {
		_, out := rpc(t, srv, `{"jsonrpc":"2.0","id":1,"method":"`+m+`"}`)
		if out["result"] == nil {
			t.Errorf("%s = %v, want an empty list so clients that probe it carry on", m, out)
		}
	}
}

func TestMCPNegotiatesTheProtocolVersion(t *testing.T) {
	srv, _ := newMCP(t)
	for asked, want := range map[string]string{"2025-03-26": "2025-03-26", "2024-11-05": "2024-11-05", "2099-01-01": ProtocolVersion, "": ProtocolVersion} {
		_, m := rpc(t, srv, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"`+asked+`"}}`)
		if got := result(t, m)["protocolVersion"]; got != want {
			t.Errorf("asked %q, got %v, want %s", asked, got, want)
		}
	}
}

func TestMCPHasNoSSEStream(t *testing.T) {
	srv, _ := newMCP(t)
	code, b := raw(t, srv, "GET", "")
	if code != http.StatusMethodNotAllowed || !strings.Contains(string(b), "stateless") {
		t.Errorf("GET /mcp = %d %s, want 405 explaining why", code, b)
	}
	if code, _ := raw(t, srv, "DELETE", ""); code != http.StatusMethodNotAllowed {
		t.Errorf("DELETE /mcp = %d, want 405 (no sessions to end)", code)
	}
}

func TestActivityIsNewestFirstAndBounded(t *testing.T) {
	_, s := newMCP(t)
	for i := range maxActivity + 7 {
		s.record(Activity{Tool: "t", Summary: string(rune('a' + i%26))})
	}
	got := s.Activity()
	if len(got) != maxActivity {
		t.Fatalf("activity = %d entries, want at most %d", len(got), maxActivity)
	}
	last := string(rune('a' + (maxActivity+6)%26))
	if got[0].Summary != last {
		t.Errorf("first entry = %q, want the newest %q", got[0].Summary, last)
	}
}

func TestClientNames(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for ua, want := range map[string]string{
		"": "agent", "claude-code/2.1.3 (cli)": "Claude", "Claude-User": "Claude", "Cursor/1.2": "Cursor",
		"python-httpx/0.27": "python-httpx", "curl/8.7.1": "curl", "mcp-inspector": "mcp-inspector",
	} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "/mcp", nil)
		c.Request.Header.Set("User-Agent", ua)
		if got := clientName(c); got != want {
			t.Errorf("%q = %q, want %q", ua, got, want)
		}
	}
}
