package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

func TestOpenIsDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "dir", "s.db")
	db, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for pragma, want := range map[string]string{"journal_mode": "wal", "synchronous": "2", "foreign_keys": "1", "busy_timeout": "5000"} {
		var got string
		if err := db.QueryRow("PRAGMA " + pragma).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s = %s, want %s", pragma, got, want)
		}
	}
	for _, table := range []string{"rules", "rule_state", "alerts", "symbol_state"} {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&n); err != nil || n != 1 {
			t.Errorf("table %s missing", table)
		}
	}
}

func TestOpenMigratesAnOlderDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	// the alerts table as the first version created it
	if _, err := old.Exec(`CREATE TABLE alerts (alert_id TEXT PRIMARY KEY, rule_id TEXT NOT NULL, user_id TEXT NOT NULL,
		symbol TEXT NOT NULL, triggered_at TEXT NOT NULL, detected_at TEXT NOT NULL, vals TEXT NOT NULL);
		INSERT INTO alerts VALUES ('a1','r1','u1','AAPL','2026-12-11','2026-12-11','{}')`); err != nil {
		t.Fatal(err)
	}
	_ = old.Close()
	for range 2 { // and again: migrations are idempotent
		db, err := Open(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		var recv, info string
		if err := db.QueryRow(`SELECT received_at, info FROM alerts WHERE alert_id='a1'`).Scan(&recv, &info); err != nil {
			t.Fatalf("migrated columns: %v", err)
		}
		if recv != "" || info != "" {
			t.Errorf("defaults = %q %q", recv, info)
		}
		_ = db.Close()
	}
}

func TestOpenRefusesWhatIsNotADatabase(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(context.Background(), filepath.Join(file, "s.db")); err == nil {
		t.Error("a path under a file must fail, not run without storage")
	}
	junk := filepath.Join(dir, "junk.db")
	if err := os.WriteFile(junk, []byte(strings.Repeat("this is not sqlite ", 512)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(context.Background(), junk); err == nil {
		t.Error("a file that is not a SQLite database must fail at start, not lose alerts later")
	}
}
