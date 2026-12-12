package rule

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"signalproof/app/store"
)

func newService(t *testing.T) (*Service, *sql.DB) {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "r.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return NewService(NewRepository(db)), db
}

type recorder struct{ added, removed []string }

func (r *recorder) RuleAdded(x Rule)   { r.added = append(r.added, x.ID) }
func (r *recorder) RuleRemoved(x Rule) { r.removed = append(r.removed, x.ID) }

func TestRulesBelongToTheirUser(t *testing.T) {
	ctx := context.Background()
	s, _ := newService(t)
	mine, err := s.Create(ctx, "alice", req(t, `{"symbols":["AAPL"],"condition":`+priceGT+`}`))
	if err != nil {
		t.Fatal(err)
	}
	theirs, _ := s.Create(ctx, "bob", req(t, `{"symbols":["MSFT"],"condition":`+priceGT+`}`))
	if rs, _ := s.List(ctx, "alice"); len(rs) != 1 || rs[0].ID != mine.ID {
		t.Fatalf("alice sees %v", rs)
	}
	if _, err := s.Get(ctx, "alice", theirs.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("alice reading bob's rule: %v, want not found", err)
	}
	if err := s.Delete(ctx, "alice", theirs.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("alice deleting bob's rule: %v, want not found", err)
	}
	if _, err := s.Get(ctx, "bob", theirs.ID); err != nil {
		t.Errorf("bob's rule must survive: %v", err)
	}
	if err := s.Delete(ctx, "alice", mine.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, "alice", mine.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("second delete: %v, want not found", err)
	}
	if _, err := s.List(ctx, ""); err == nil {
		t.Error("an empty user id is a validation error")
	}
}

func TestStoredRulesKeepEverythingAndOrder(t *testing.T) {
	ctx := context.Background()
	s, _ := newService(t)
	clock := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	s.now = func() time.Time { clock = clock.Add(time.Second); return clock }
	var ids []string
	for _, name := range []string{"first", "second", "third"} {
		r, err := s.Create(ctx, "u", req(t, `{"name":"`+name+`","symbols":["EUR/USD","AAPL"],"condition":{"all":[`+priceGT+`]}}`))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, r.ID)
	}
	rs, _ := s.List(ctx, "u")
	for i, r := range rs {
		if r.ID != ids[i] {
			t.Fatalf("order = %v, want creation order %v", rs, ids)
		}
	}
	got := rs[1]
	if got.Name != "second" || strings.Join(got.Symbols, ",") != "EUR/USD,AAPL" || got.Cond == nil || got.Mode != "stream" ||
		!got.CreatedAt.Equal(time.Date(2026, 12, 12, 15, 0, 2, 0, time.UTC)) || !json.Valid(got.Condition) {
		t.Errorf("stored rule = %+v", got)
	}
}

func TestWatchersSeeEveryChangeAndStartUp(t *testing.T) {
	ctx := context.Background()
	s, db := newService(t)
	w := &recorder{}
	s.Watch(w)
	a, _ := s.Create(ctx, "u", req(t, `{"symbols":["AAPL"],"condition":`+priceGT+`}`))
	b, _ := s.Create(ctx, "u", req(t, `{"symbols":["AAPL"],"condition":`+priceGT+`}`))
	_ = s.Delete(ctx, "u", a.ID)
	if strings.Join(w.added, ",") != a.ID+","+b.ID || strings.Join(w.removed, ",") != a.ID {
		t.Fatalf("watcher saw added=%v removed=%v", w.added, w.removed)
	}
	// After a restart, Activate hands every stored rule to the engine again.
	fresh := NewService(NewRepository(db))
	w2 := &recorder{}
	fresh.Watch(w2)
	if n, err := fresh.Activate(ctx); err != nil || n != 1 || len(w2.added) != 1 || w2.added[0] != b.ID {
		t.Errorf("activate = %d %v, added %v", n, err, w2.added)
	}
}

func TestDeleteTakesTheStateButKeepsAlerts(t *testing.T) {
	ctx := context.Background()
	s, db := newService(t)
	r, _ := s.Create(ctx, "u", req(t, `{"symbols":["AAPL"],"condition":`+priceGT+`}`))
	if _, err := db.Exec(`INSERT INTO rule_state VALUES (?, 'AAPL', '{}')`, r.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO alerts (alert_id, rule_id, user_id, symbol, triggered_at, detected_at, vals) VALUES ('a1', ?, 'u', 'AAPL', 't', 't', '{}')`, r.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, "u", r.ID); err != nil {
		t.Fatal(err)
	}
	var states, alerts int
	_ = db.QueryRow(`SELECT COUNT(*) FROM rule_state`).Scan(&states)
	_ = db.QueryRow(`SELECT COUNT(*) FROM alerts`).Scan(&alerts)
	if states != 0 || alerts != 1 {
		t.Errorf("states=%d alerts=%d, want the state gone and the alert kept as history", states, alerts)
	}
}

func TestARuleThatNoLongerParsesDoesNotBlockTheRest(t *testing.T) {
	ctx := context.Background()
	s, db := newService(t)
	good, _ := s.Create(ctx, "u", req(t, `{"symbols":["AAPL"],"condition":`+priceGT+`}`))
	if _, err := db.Exec(`INSERT INTO rules VALUES ('r_old', 'u', 'old', '["AAPL"]', '{"left":{"vibes":{}},"op":"gt","right":{"value":1}}', 'stream', '2026-01-01T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	rs, err := s.All(ctx)
	if err != nil || len(rs) != 1 || rs[0].ID != good.ID {
		t.Errorf("all = %v %v, want only the rule that parses", rs, err)
	}
}

func TestRulesOverHTTP(t *testing.T) {
	s, _ := newService(t)
	gin.SetMode(gin.TestMode)
	r := gin.New()
	NewController(s, slog.New(slog.NewTextHandler(io.Discard, nil))).Register(r)
	do := func(method, path, body string) (int, map[string]any) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		var out map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}
	if code, out := do("GET", "/users/nobody/rules", ""); code != 200 || out["rules"] == nil || len(out["rules"].([]any)) != 0 {
		t.Errorf("no rules = %d %v, want an empty list, not null", code, out)
	}
	code, out := do("POST", "/users/u/rules", `{"symbols":["AAPL"],"condition":`+priceGT+`}`)
	if code != 201 || out["rule_id"] == nil || out["mode"] != "stream" {
		t.Fatalf("create = %d %v", code, out)
	}
	id := out["rule_id"].(string)
	if code, out := do("GET", "/users/u/rules/"+id, ""); code != 200 || out["rule_id"] != id {
		t.Errorf("get = %d %v", code, out)
	}
	if code, out := do("GET", "/users/u/rules/r_nope", ""); code != 404 || !strings.Contains(out["error"].(string), "r_nope not found for user u") {
		t.Errorf("missing = %d %v", code, out)
	}
	if code, _ := do("POST", "/users/u/rules", `{"symbols":`); code != http.StatusBadRequest {
		t.Errorf("malformed = %d", code)
	}
	if code, out := do("DELETE", "/users/u/rules/"+id, ""); code != 200 || out["deleted"] != id {
		t.Errorf("delete = %d %v", code, out)
	}
}
