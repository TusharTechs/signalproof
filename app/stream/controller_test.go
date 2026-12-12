package stream

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func evalAPI(t *testing.T, token string) (*harness, http.Handler) {
	t.Helper()
	h := newHarness(t, filepath.Join(t.TempDir(), "c.db"))
	gin.SetMode(gin.TestMode)
	r := gin.New()
	NewController(h.engine, token, slog.New(slog.NewTextHandler(io.Discard, nil))).Register(r)
	return h, r
}

func post(t *testing.T, api http.Handler, body string, header ...string) (int, string) {
	t.Helper()
	req := httptest.NewRequest("POST", "/eval/ticks", strings.NewReader(body))
	if len(header) == 2 {
		req.Header.Set(header[0], header[1])
	}
	w := httptest.NewRecorder()
	api.ServeHTTP(w, req)
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(w.Body.Bytes(), &e) == nil && e.Error != "" {
		return w.Code, e.Error
	}
	return w.Code, w.Body.String()
}

func TestEvalTicksRejectsBadRequestsWithAReason(t *testing.T) {
	_, api := evalAPI(t, "")
	many := `{"ticks":[` + strings.Repeat(`{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"},`, MaxEvalTicks) +
		`{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`
	for _, c := range []struct{ body, want string }{
		{`{}`, `body must be {"ticks"`},
		{`{"ticks": "x"}`, `field "ticks"`},
		{`{"ticks":[{"price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0]: "symbol" is required`},
		{`{"ticks":[{"symbol":"EVAL:A","timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[0]: EVAL:A: "price" must be a finite number`},
		{`{"ticks":[{"symbol":"EVAL:A","price":1}]}`, `"timestamp" is required`},
		{`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"12/12/2026 15:00"}]}`, "is not RFC 3339"},
		{`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":{"t":1}}]}`, "unix seconds/milliseconds"},
		{`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:01Z"},{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, "before the previous tick"},
		{many, fmt.Sprintf("at most %d per request", MaxEvalTicks)},
	} {
		code, body := post(t, api, c.body)
		if code != http.StatusBadRequest || !strings.Contains(body, c.want) {
			t.Errorf("%.80s: %d %s, want 400 mentioning %q", c.body, code, body, c.want)
		}
	}
}

func TestEvalTimestampFormats(t *testing.T) {
	want := time.Date(2026, 12, 12, 15, 0, 0, 120_000_000, time.UTC)
	for _, raw := range []string{`"2026-12-12T15:00:00.120Z"`, `"2026-12-12T19:00:00.120+04:00"`, `1797087600.12`, `1797087600120`} {
		got, err := parseTimestamp(json.RawMessage(raw))
		if err != nil || !got.Equal(want) || got.Location() != time.UTC {
			t.Errorf("%s = %s %v, want %s", raw, got, err, want)
		}
	}
}

func TestEvalTicksAreAcceptedAllOrNothing(t *testing.T) {
	h, api := evalAPI(t, "")
	id := h.rule("u1", `{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":5}}}`)
	code, body := post(t, api, `{"ticks":[{"symbol":"EVAL:A","price":6,"timestamp":"2026-12-12T15:00:00Z"},{"symbol":"EVAL:A","price":7,"timestamp":"2026-12-12T15:00:00Z"}]}`)
	if code != 200 || !strings.Contains(body, `"accepted":2`) {
		t.Fatalf("%d %s", code, body)
	}
	as := h.alerts("u1")
	if len(as) != 1 || as[0].RuleID != id || as[0].Values["price"] != 6 {
		t.Fatalf("alerts = %+v", as)
	}
	if !as[0].TriggeredAt.Equal(time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)) {
		t.Errorf("an EVAL tick keeps its own timestamp, got %s", as[0].TriggeredAt)
	}
}

func TestEvalTokenIsCheckedWhenConfigured(t *testing.T) {
	_, api := evalAPI(t, "s3cret")
	body := `{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`
	if code, _ := post(t, api, body); code != http.StatusUnauthorized {
		t.Errorf("no header = %d, want 401", code)
	}
	if code, _ := post(t, api, body, "Authorization", "Bearer wrong"); code != http.StatusUnauthorized {
		t.Errorf("wrong token = %d, want 401", code)
	}
	if code, _ := post(t, api, body, "Authorization", "Bearer s3cret"); code != http.StatusOK {
		t.Errorf("right token = %d, want 200", code)
	}
}

func TestHistoryEndpoint(t *testing.T) {
	h, api := evalAPI(t, "")
	get := func(q string) (int, map[string]any) {
		w := httptest.NewRecorder()
		api.ServeHTTP(w, httptest.NewRequest("GET", "/history"+q, nil))
		var out map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}
	if code, out := get(""); code != 400 || !strings.Contains(out["error"].(string), "symbol is required") {
		t.Errorf("no symbol = %d %v", code, out)
	}
	if code, out := get("?symbol=EVAL:NONE"); code != 404 || !strings.Contains(out["error"].(string), "create a rule") {
		t.Errorf("unknown symbol = %d %v", code, out)
	}
	h.rule("u1", `{"symbols":["EVAL:H"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1000}}}`)
	h.send(tick("EVAL:H", 1, 0), tick("EVAL:H", 2, 300*time.Millisecond), tick("EVAL:H", 3, 2*time.Second))
	code, out := get("?symbol=EVAL:H")
	pts, _ := out["points"].([]any)
	if code != 200 || len(pts) != 2 {
		t.Fatalf("history = %d %v, want 2 points (one per second, latest price wins)", code, out)
	}
	if first := pts[0].([]any); first[1] != 2.0 {
		t.Errorf("first second's price = %v, want 2", first[1])
	}
}
