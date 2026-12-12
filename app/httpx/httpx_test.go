package httpx

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func decode(t *testing.T, body string) error {
	t.Helper()
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/", strings.NewReader(body))
	var v struct {
		Name    string   `json:"name"`
		Symbols []string `json:"symbols"`
	}
	return DecodeJSON(c, &v)
}

func TestDecodeJSONSaysWhatToFix(t *testing.T) {
	for _, c := range []struct{ body, want string }{
		{``, "body is empty"},
		{`{"name": `, "malformed JSON"},
		{`{"name": "x",}`, "at byte"},
		{`{"symbols": "AAPL"}`, `field "symbols" must be []string`},
		{`{"name": 3}`, `field "name" must be string, got JSON number`},
	} {
		err := decode(t, c.body)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: err = %v, want it to mention %q", c.body, err, c.want)
		}
	}
	if err := decode(t, `{"name":"ok","symbols":["AAPL"]}`); err != nil {
		t.Errorf("valid body: %v", err)
	}
}

func TestBodiesOverTheLimitAreRefused(t *testing.T) {
	big := `{"name":"` + strings.Repeat("x", MaxBody) + `"}`
	if err := decode(t, big); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Errorf("err = %v, want too large", err)
	}
}

func TestErrorWritesOneJSONShape(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	Error(c, http.StatusBadRequest, `condition.op: unknown operator "between"`)
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != 400 || len(out) != 1 || out["error"] == nil {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if !c.IsAborted() {
		t.Error("an error must stop the handler chain")
	}
	if !bytes.Contains(w.Body.Bytes(), []byte(`between`)) {
		t.Errorf("body %s", w.Body)
	}
}
