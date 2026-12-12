// Package store opens the SQLite database and applies the schema.
package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite" // pure-Go driver: no cgo, static binary
)

const schema = `
CREATE TABLE IF NOT EXISTS rules (
	rule_id    TEXT PRIMARY KEY,
	user_id    TEXT NOT NULL,
	name       TEXT NOT NULL,
	symbols    TEXT NOT NULL, -- JSON array
	condition  TEXT NOT NULL, -- JSON, as submitted
	mode       TEXT NOT NULL, -- stream | daily
	created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS rules_user ON rules(user_id, created_at);

-- Per (rule, symbol) evaluation state. Written in the same transaction as the alert
-- it produces, so a firing is never lost and never repeated across kill -9.
CREATE TABLE IF NOT EXISTS rule_state (
	rule_id TEXT NOT NULL,
	symbol  TEXT NOT NULL,
	state   TEXT NOT NULL, -- JSON condition.State
	PRIMARY KEY (rule_id, symbol)
);

CREATE TABLE IF NOT EXISTS alerts (
	alert_id     TEXT PRIMARY KEY, -- deterministic: rule, symbol, firing number
	rule_id      TEXT NOT NULL,
	user_id      TEXT NOT NULL,
	symbol       TEXT NOT NULL,
	triggered_at TEXT NOT NULL,
	received_at  TEXT NOT NULL DEFAULT '', -- stream alerts: when the tick reached the engine
	detected_at  TEXT NOT NULL,
	vals         TEXT NOT NULL,
	info         TEXT NOT NULL DEFAULT '' -- news alerts: headline, source, item id
);
CREATE INDEX IF NOT EXISTS alerts_user_detected ON alerts(user_id, detected_at);

-- Candle/indicator inputs of EVAL: symbols, which have no other source after a restart.
CREATE TABLE IF NOT EXISTS symbol_state (
	symbol TEXT PRIMARY KEY,
	state  TEXT NOT NULL
);
`

// migrations upgrade databases created by earlier versions; each is idempotent.
var migrations = []string{
	`ALTER TABLE alerts ADD COLUMN received_at TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE alerts ADD COLUMN info TEXT NOT NULL DEFAULT ''`,
}

// Open opens (creating if needed) the database at path.
func Open(ctx context.Context, path string) (*sql.DB, error) {
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// One writer connection: SQLite serialises writes anyway, this avoids SQLITE_BUSY.
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	for _, m := range migrations {
		if _, err := db.ExecContext(ctx, m); err != nil && !strings.Contains(err.Error(), "duplicate column") {
			_ = db.Close()
			return nil, fmt.Errorf("migrate: %w", err)
		}
	}
	return db, nil
}
