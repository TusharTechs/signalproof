// Package journal commits alerts together with the rule state that produced them.
// Both the stream engine and the daily worker go through it, so "one firing,
// one alert, also after kill -9" is implemented exactly once.
package journal

import (
	"context"
	"database/sql"
	"encoding/json"

	"signalproof/app/alert"
	"signalproof/app/condition"
)

// Key identifies the evaluation state of one rule on one symbol.
type Key struct{ Rule, Symbol string }

// Entry is a state to persist.
type Entry struct {
	Key   Key
	State condition.State
}

// Journal is the durable record of rule state and alerts.
type Journal struct{ db *sql.DB }

// New builds a journal.
func New(db *sql.DB) *Journal { return &Journal{db: db} }

// Commit writes alerts and states atomically; extra runs in the same transaction.
// The alert id is deterministic (rule, symbol, firing number), so a replay collides
// on the primary key instead of duplicating.
func (j *Journal) Commit(ctx context.Context, alerts []alert.Alert, states []Entry, extra func(*sql.Tx) error) error {
	if len(alerts) == 0 && len(states) == 0 && extra == nil {
		return nil
	}
	tx, err := j.db.BeginTx(ctx, nil)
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
		defer func() { _ = stmt.Close() }()
		for _, s := range states {
			b, err := json.Marshal(s.State)
			if err != nil {
				return err
			}
			if _, err := stmt.ExecContext(ctx, s.Key.Rule, s.Key.Symbol, string(b), s.Key.Rule); err != nil {
				return err
			}
		}
	}
	if extra != nil {
		if err := extra(tx); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// States loads every persisted rule state.
func (j *Journal) States(ctx context.Context) (map[Key]condition.State, error) {
	rows, err := j.db.QueryContext(ctx, `SELECT rule_id, symbol, state FROM rule_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[Key]condition.State{}
	for rows.Next() {
		var k Key
		var b string
		if err := rows.Scan(&k.Rule, &k.Symbol, &b); err != nil {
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

// Clone deep-copies a state so it can be persisted while evaluation continues.
func Clone(st *condition.State) condition.State {
	c := *st
	c.Seen = append([]string(nil), st.Seen...)
	if len(st.Prev) > 0 {
		c.Prev = make(map[int]*condition.Pair, len(st.Prev))
		for k, v := range st.Prev {
			p := *v
			c.Prev[k] = &p
		}
	}
	return c
}
