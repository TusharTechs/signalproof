package journal

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"signalproof/app/alert"
	"signalproof/app/condition"
	"signalproof/app/store"
)

func openDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "j.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func addRule(t *testing.T, db *sql.DB, id string) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO rules (rule_id, user_id, name, symbols, condition, mode, created_at)
		VALUES (?, 'u1', 'r', '["EVAL:A"]', '{}', 'stream', '2026-12-12T00:00:00Z')`, id)
	if err != nil {
		t.Fatal(err)
	}
}

func firing(rule string, gen int64) alert.Alert {
	now := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	return alert.Alert{AlertID: alert.ID(rule, "EVAL:A", gen), RuleID: rule, UserID: "u1", Symbol: "EVAL:A",
		TriggeredAt: now, DetectedAt: now, Values: map[string]float64{"price": 1}}
}

func count(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ` + table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestAlertAndStateCommitTogetherOrNotAtAll(t *testing.T) {
	db := openDB(t)
	addRule(t, db, "r1")
	j := New(db)
	st := condition.State{Active: true, Gen: 1}
	boom := errors.New("disk full")
	err := j.Commit(context.Background(), []alert.Alert{firing("r1", 1)}, []Entry{{Key{"r1", "EVAL:A"}, st}},
		func(*sql.Tx) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if count(t, db, "alerts") != 0 || count(t, db, "rule_state") != 0 {
		t.Fatal("a failed commit left an alert or a state behind")
	}
	if err := j.Commit(context.Background(), []alert.Alert{firing("r1", 1)}, []Entry{{Key{"r1", "EVAL:A"}, st}}, nil); err != nil {
		t.Fatal(err)
	}
	if count(t, db, "alerts") != 1 || count(t, db, "rule_state") != 1 {
		t.Fatal("a successful commit must write both")
	}
}

func TestReplayingAFiringDoesNotDuplicate(t *testing.T) {
	db := openDB(t)
	addRule(t, db, "r1")
	j := New(db)
	for range 3 { // e.g. a crash after commit, before the state was published in memory
		if err := j.Commit(context.Background(), []alert.Alert{firing("r1", 1)}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t, db, "alerts"); n != 1 {
		t.Fatalf("%d alerts, want 1: the deterministic id must collide", n)
	}
	if err := j.Commit(context.Background(), []alert.Alert{firing("r1", 2)}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if n := count(t, db, "alerts"); n != 2 {
		t.Fatalf("%d alerts, want 2: the next firing is a new alert", n)
	}
}

func TestStateOfADeletedRuleIsNotResurrected(t *testing.T) {
	db := openDB(t)
	j := New(db)
	if err := j.Commit(context.Background(), nil, []Entry{{Key{"gone", "EVAL:A"}, condition.State{Active: true}}}, nil); err != nil {
		t.Fatal(err)
	}
	if count(t, db, "rule_state") != 0 {
		t.Fatal("state was written for a rule that does not exist")
	}
}

func TestStatesRoundTrip(t *testing.T) {
	db := openDB(t)
	addRule(t, db, "r1")
	j := New(db)
	in := condition.State{Active: true, Gen: 7, Cursor: "2026-12-11", Seen: []string{"n1", "n2"},
		Prev: map[int]*condition.Pair{0: {L: 1.5, R: 2}, 3: {L: -1, R: 0}}}
	if err := j.Commit(context.Background(), nil, []Entry{{Key{"r1", "AAPL"}, in}}, nil); err != nil {
		t.Fatal(err)
	}
	in.Gen = 8 // an update overwrites
	if err := j.Commit(context.Background(), nil, []Entry{{Key{"r1", "AAPL"}, in}}, nil); err != nil {
		t.Fatal(err)
	}
	all, err := j.States(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out, ok := all[Key{"r1", "AAPL"}]
	if !ok || len(all) != 1 || out.Gen != 8 || !out.Active || out.Cursor != in.Cursor || len(out.Seen) != 2 ||
		out.Prev[0].L != 1.5 || out.Prev[3].R != 0 {
		t.Fatalf("states = %+v", all)
	}
}

func TestCloneIsDeep(t *testing.T) {
	src := condition.State{Gen: 1, Seen: []string{"a"}, Prev: map[int]*condition.Pair{0: {L: 1, R: 2}}}
	c := Clone(&src)
	c.Prev[0].L = 99
	c.Seen[0] = "z"
	c.Gen = 5
	if src.Prev[0].L != 1 || src.Seen[0] != "a" || src.Gen != 1 {
		t.Fatalf("clone shares memory with the original: %+v", src)
	}
}

func TestEmptyCommitTouchesNothing(t *testing.T) {
	db := openDB(t)
	_ = db.Close() // any use of the database would fail now
	if err := New(db).Commit(context.Background(), nil, nil, nil); err != nil {
		t.Fatalf("an empty commit must not open a transaction: %v", err)
	}
}
