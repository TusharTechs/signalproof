// Package agent lets AI agents use the engine natively: an MCP server (Model Context
// Protocol, Streamable HTTP transport) at /mcp, and a plain-text guide at /llms.txt.
//
// Any MCP client connects with one line, e.g.
//
//	claude mcp add --transport http signalproof https://<host>/mcp
//
// and can then create, backtest, list and delete alert rules and read alerts in plain
// language. The tools call the same services as the REST API, so an agent's rule is
// validated, stored, evaluated and delivered exactly like any other.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"signalproof/app/alert"
	"signalproof/app/daily"
	"signalproof/app/httpx"
	"signalproof/app/rule"
)

// ProtocolVersion is the newest MCP revision this server speaks.
const ProtocolVersion = "2025-06-18"

var supportedVersions = map[string]bool{"2025-06-18": true, "2025-03-26": true, "2024-11-05": true}

// Server answers MCP requests with the engine's services.
type Server struct {
	rules    *rule.Service
	alerts   *alert.Repository
	backtest *daily.Backtester
	status   func(ctx context.Context) any
	log      *slog.Logger
	tools    []tool
	byName   map[string]tool

	mu       sync.Mutex
	activity []Activity // newest last, bounded
}

// Activity is one tool call by an agent, shown live in the UI.
type Activity struct {
	At      time.Time `json:"at"`
	Client  string    `json:"client"`
	Tool    string    `json:"tool"`
	UserID  string    `json:"user_id,omitempty"`
	Summary string    `json:"summary"`
	OK      bool      `json:"ok"`
}

const maxActivity = 50

// New builds the MCP server.
func New(rules *rule.Service, alerts *alert.Repository, bt *daily.Backtester, status func(context.Context) any, log *slog.Logger) *Server {
	s := &Server{rules: rules, alerts: alerts, backtest: bt, status: status, log: log}
	s.tools = s.toolset()
	s.byName = map[string]tool{}
	for _, t := range s.tools {
		s.byName[t.Name] = t
	}
	return s
}

// Register mounts /mcp, /llms.txt and the activity feed.
func (s *Server) Register(r gin.IRouter) {
	r.POST("/mcp", s.handle)
	r.GET("/mcp", func(c *gin.Context) {
		c.Header("Allow", "POST")
		httpx.Error(c, http.StatusMethodNotAllowed, "this MCP server is stateless: POST JSON-RPC requests to /mcp (Streamable HTTP, no SSE stream)")
	})
	r.DELETE("/mcp", func(c *gin.Context) { c.Status(http.StatusMethodNotAllowed) })
	r.GET("/llms.txt", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/plain; charset=utf-8", []byte(llmsTxt(baseURL(c))))
	})
	r.GET("/agent/activity", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"activity": s.Activity()}) })
}

// Activity returns recent agent tool calls, newest first.
func (s *Server) Activity() []Activity {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Activity, len(s.activity))
	for i, a := range s.activity {
		out[len(out)-1-i] = a
	}
	return out
}

func (s *Server) record(a Activity) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.activity = append(s.activity, a)
	if len(s.activity) > maxActivity {
		s.activity = append([]Activity(nil), s.activity[len(s.activity)-maxActivity:]...)
	}
}

// ---- JSON-RPC ----

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

const (
	errParse          = -32700
	errInvalidRequest = -32600
	errMethodNotFound = -32601
	errInvalidParams  = -32602
)

func (s *Server) handle(c *gin.Context) {
	body, err := httpx.ReadBody(c)
	if err != nil {
		c.JSON(http.StatusBadRequest, response{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{errParse, err.Error()}})
		return
	}
	trimmed := strings.TrimSpace(string(body))
	if strings.HasPrefix(trimmed, "[") { // a batch (2025-03-26)
		var reqs []request
		if err := json.Unmarshal(body, &reqs); err != nil {
			c.JSON(http.StatusBadRequest, response{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{errParse, "invalid JSON: " + err.Error()}})
			return
		}
		var out []response
		for _, r := range reqs {
			if resp, ok := s.dispatch(c, r); ok {
				out = append(out, resp)
			}
		}
		if len(out) == 0 {
			c.Status(http.StatusAccepted)
			return
		}
		c.JSON(http.StatusOK, out)
		return
	}
	var r request
	if err := json.Unmarshal(body, &r); err != nil {
		c.JSON(http.StatusBadRequest, response{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{errParse, "invalid JSON: " + err.Error()}})
		return
	}
	resp, ok := s.dispatch(c, r)
	if !ok {
		c.Status(http.StatusAccepted) // a notification or a response: nothing to answer
		return
	}
	c.JSON(http.StatusOK, resp)
}

// dispatch answers one message; ok is false for notifications.
func (s *Server) dispatch(c *gin.Context, r request) (response, bool) {
	if len(r.ID) == 0 || string(r.ID) == "null" {
		return response{}, false
	}
	resp := response{JSONRPC: "2.0", ID: r.ID}
	if r.JSONRPC != "2.0" || r.Method == "" {
		resp.Error = &rpcError{errInvalidRequest, `expected {"jsonrpc": "2.0", "id": ..., "method": ...}`}
		return resp, true
	}
	switch r.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(r.Params, &p)
		v := ProtocolVersion
		if supportedVersions[p.ProtocolVersion] {
			v = p.ProtocolVersion
		}
		resp.Result = map[string]any{
			"protocolVersion": v,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": "signalproof", "title": "SignalProof market alerts", "version": "1.0.0"},
			"instructions":    instructions,
		}
	case "ping":
		resp.Result = map[string]any{}
	case "tools/list":
		resp.Result = map[string]any{"tools": s.tools}
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(r.Params, &p); err != nil || p.Name == "" {
			resp.Error = &rpcError{errInvalidParams, `params must be {"name": "<tool>", "arguments": {...}}`}
			return resp, true
		}
		t, ok := s.byName[p.Name]
		if !ok {
			resp.Error = &rpcError{errInvalidParams, fmt.Sprintf("unknown tool %q, see tools/list", p.Name)}
			return resp, true
		}
		resp.Result = s.call(c, t, p.Arguments)
	case "resources/list":
		resp.Result = map[string]any{"resources": []any{}}
	case "prompts/list":
		resp.Result = map[string]any{"prompts": []any{}}
	default:
		resp.Error = &rpcError{errMethodNotFound, fmt.Sprintf("method %q is not supported: use initialize, tools/list, tools/call, ping", r.Method)}
	}
	return resp, true
}

// toolError is a mistake in the arguments: the agent sees the message and can fix it.
type toolError struct{ msg string }

func (e *toolError) Error() string { return e.msg }

func (s *Server) call(c *gin.Context, t tool, args json.RawMessage) map[string]any {
	if len(args) == 0 || string(args) == "null" {
		args = json.RawMessage("{}")
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 110*time.Second)
	defer cancel()
	out, summary, err := t.run(ctx, args)
	var uid struct {
		UserID string `json:"user_id"`
	}
	_ = json.Unmarshal(args, &uid)
	act := Activity{At: time.Now().UTC(), Client: clientName(c), Tool: t.Name, UserID: uid.UserID, Summary: summary, OK: err == nil}
	if err != nil {
		var te *toolError
		var ve *rule.ValidationError
		var ue *daily.UnsupportedError
		msg := err.Error()
		switch {
		case errors.As(err, &te), errors.As(err, &ve), errors.As(err, &ue), errors.Is(err, rule.ErrNotFound):
		default:
			s.log.Error("mcp tool failed", "tool", t.Name, "err", err)
		}
		act.Summary = msg
		s.record(act)
		return map[string]any{"isError": true, "content": []any{map[string]any{"type": "text", "text": msg}}}
	}
	s.record(act)
	b, _ := json.MarshalIndent(out, "", "  ")
	return map[string]any{
		"content":           []any{map[string]any{"type": "text", "text": string(b)}},
		"structuredContent": out,
	}
}

func clientName(c *gin.Context) string {
	ua := c.GetHeader("User-Agent")
	switch {
	case ua == "":
		return "agent"
	case strings.Contains(strings.ToLower(ua), "claude"):
		return "Claude"
	case strings.Contains(strings.ToLower(ua), "cursor"):
		return "Cursor"
	}
	if i := strings.IndexAny(ua, "/ "); i > 0 {
		return ua[:i]
	}
	return ua
}

func baseURL(c *gin.Context) string {
	scheme := "http"
	if c.Request.TLS != nil || c.GetHeader("X-Forwarded-Proto") == "https" {
		scheme = "https"
	}
	return scheme + "://" + c.Request.Host
}
