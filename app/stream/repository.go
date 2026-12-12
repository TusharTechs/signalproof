package stream

import (
	"context"
	"database/sql"
	"encoding/json"

	"signalproof/app/alert"
	"signalproof/app/condition"
)

// Repository persists evaluation state, alerts and EVAL: symbol state.
type Repository struct{ db *sql.DB }

// NewRepository builds a repository.
func NewRepository(db *sql.DB) *Repository { return &Repository{db: db} }

type stateKey struct{ rule, symbol string }

type stateRow struct {
	key   stateKey
	state condition.State
}

type symbolRow struct {
	symbol string
	state  []byte
}

// Commit writes alerts with the rule state that produced them in one transaction:
// after kill -9 either both exist or neither, so an alert is never repeated or lost.
func (r *Repository) Commit(ctx context.Context, alerts []alert.Alert, states []stateRow, symbols []symbolRow) error {
	if len(alerts) == 0 && len(states) == 0 && len(symbols) == 0 {
		return nil
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := alert.Insert(ctx, tx, alerts); err != nil {
		return err
	}
	if len(states) > 0 {
		// Only rules that still exist: a rule deleted meanwhile must not come back.
		stmt, err := tx.PrepareContext(ctx, `INSERT INTO rule_state (rule_id, symbol, state)
			SELECT ?, ?, ? WHERE EXISTS (SELECT 1 FROM rules WHERE rule_id = ?)
			ON CONFLICT(rule_id, symbol) DO UPDATE SET state = excluded.state`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, s := range states {
			b, err := json.Marshal(s.state)
			if err != nil {
				return err
			}
			if _, err := stmt.ExecContext(ctx, s.key.rule, s.key.symbol, string(b), s.key.rule); err != nil {
				return err
			}
		}
	}
	for _, s := range symbols {
		if _, err := tx.ExecContext(ctx, `INSERT INTO symbol_state (symbol, state) VALUES (?, ?)
			ON CONFLICT(symbol) DO UPDATE SET state = excluded.state`, s.symbol, string(s.state)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// States loads every rule state.
func (r *Repository) States(ctx context.Context) (map[stateKey]condition.State, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[stateKey]condition.State{}
	for rows.Next() {
		var k stateKey
		var b string
		if err := rows.Scan(&k.rule, &k.symbol, &b); err != nil {
			return nil, err
		}
		var st condition.State
		if err := json.Unmarshal([]byte(b), &st); err != nil {
			return nil, err
		}
		out[k] = st
	}
	return out, rows.Err()
}

// Symbols loads persisted symbol state.
func (r *Repository) Symbols(ctx context.Context) (map[string][]byte, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT symbol, state FROM symbol_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]byte{}
	for rows.Next() {
		var s, b string
		if err := rows.Scan(&s, &b); err != nil {
			return nil, err
		}
		out[s] = []byte(b)
	}
	return out, rows.Err()
}
