package alert

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"signalproof/app/store"
)

func TestAlertsOverHTTP(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "a.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`INSERT INTO rules VALUES ('r1','u1','BTC breakout','["BTC/USD"]','{}','stream','2026-12-12T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	var as []Alert
	for i := range 5 {
		at := base.Add(time.Duration(i) * time.Minute)
		as = append(as, Alert{AlertID: ID("r1", "BTC/USD", int64(i+1)), RuleID: "r1", UserID: "u1", Symbol: "BTC/USD",
			TriggeredAt: at, ReceivedAt: at.Add(40 * time.Millisecond), DetectedAt: at.Add(45 * time.Millisecond),
			Values: map[string]float64{"price": float64(47800 + i)}})
	}
	as = append(as, Alert{AlertID: "other", RuleID: "r9", UserID: "u2", Symbol: "AAPL", TriggeredAt: base, DetectedAt: base,
		Info: map[string]string{"title": "Apple declares dividend"}})
	tx, _ := db.BeginTx(ctx, nil)
	if err := Insert(ctx, tx, as); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	gin.SetMode(gin.TestMode)
	r := gin.New()
	NewController(NewRepository(db), slog.New(slog.NewTextHandler(io.Discard, nil))).Register(r)
	get := func(q string) (int, []map[string]any, string) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", q, nil))
		var out struct {
			Alerts []map[string]any `json:"alerts"`
			Error  string           `json:"error"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out.Alerts, out.Error
	}

	code, all, _ := get("/users/u1/alerts")
	if code != 200 || len(all) != 5 {
		t.Fatalf("u1 alerts = %d %d, want only their own 5", code, len(all))
	}
	if all[0]["rule_name"] != "BTC breakout" || all[0]["triggered_at"] != "2026-12-12T15:00:00.000Z" || all[4]["values"].(map[string]any)["price"] != 47804.0 {
		t.Errorf("first/last = %v / %v, want oldest first with the rule's name", all[0], all[4])
	}
	if _, got, _ := get("/users/u1/alerts?since=2026-12-12T15:02:00Z"); len(got) != 3 {
		t.Errorf("since RFC 3339 = %d, want 3", len(got))
	}
	if _, got, _ := get("/users/u1/alerts?since=1797087720"); len(got) != 3 { // 15:02:00 in unix seconds
		t.Errorf("since unix = %d, want 3", len(got))
	}
	if _, got, _ := get("/users/u1/alerts?limit=2"); len(got) != 2 || got[0]["alert_id"] != all[0]["alert_id"] {
		t.Errorf("limit = %v, want the oldest 2", got)
	}
	if _, got, _ := get("/users/u2/alerts"); len(got) != 1 || got[0]["info"].(map[string]any)["title"] != "Apple declares dividend" {
		t.Errorf("news alert = %v, want its info kept", got)
	}
	if code, got, _ := get("/users/nobody/alerts"); code != 200 || got == nil || len(got) != 0 {
		t.Errorf("no alerts = %d %v, want an empty list, not null", code, got)
	}
	for _, q := range []string{"?limit=0", "?limit=10001", "?limit=ten", "?since=yesterday"} {
		if code, _, msg := get("/users/u1/alerts" + q); code != 400 || (!strings.Contains(msg, "limit") && !strings.Contains(msg, "since")) {
			t.Errorf("%s = %d %q, want 400 with a reason", q, code, msg)
		}
	}
	if n, _ := NewRepository(db).Count(ctx); n != 6 {
		t.Errorf("count = %d", n)
	}
}
