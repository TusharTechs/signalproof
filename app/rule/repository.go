package rule

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"signalproof/app/condition"
)

// ErrNotFound is returned for an unknown rule of a user.
var ErrNotFound = errors.New("rule not found")

// Repository stores rules in SQLite.
type Repository struct{ db *sql.DB }

// NewRepository builds a repository.
func NewRepository(db *sql.DB) *Repository { return &Repository{db: db} }

// Insert stores a new rule.
func (r *Repository) Insert(ctx context.Context, x Rule) error {
	syms, err := json.Marshal(x.Symbols)
	if err != nil {
		return err
	}
	_, err = r.db.ExecContext(ctx,
		`INSERT INTO rules (rule_id, user_id, name, symbols, condition, mode, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		x.ID, x.UserID, x.Name, string(syms), string(x.Condition), string(x.Mode), x.CreatedAt.UTC().Format(time.RFC3339Nano))
	return err
}

// List returns a user's rules, oldest first.
func (r *Repository) List(ctx context.Context, userID string) ([]Rule, error) {
	return r.query(ctx, `SELECT rule_id, user_id, name, symbols, condition, mode, created_at FROM rules WHERE user_id = ? ORDER BY created_at, rule_id`, userID)
}

// All returns every rule, for loading the engine on start.
func (r *Repository) All(ctx context.Context) ([]Rule, error) {
	return r.query(ctx, `SELECT rule_id, user_id, name, symbols, condition, mode, created_at FROM rules ORDER BY created_at, rule_id`)
}

// Get returns one rule of a user.
func (r *Repository) Get(ctx context.Context, userID, ruleID string) (Rule, error) {
	rs, err := r.query(ctx, `SELECT rule_id, user_id, name, symbols, condition, mode, created_at FROM rules WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	if err != nil {
		return Rule{}, err
	}
	if len(rs) == 0 {
		return Rule{}, ErrNotFound
	}
	return rs[0], nil
}

// Delete removes a rule and its evaluation state. Alerts stay as history.
func (r *Repository) Delete(ctx context.Context, userID, ruleID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `DELETE FROM rules WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM rule_state WHERE rule_id = ?`, ruleID); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *Repository) query(ctx context.Context, q string, args ...any) ([]Rule, error) {
	rows, err := r.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Rule
	for rows.Next() {
		var x Rule
		var syms, cond, mode, created string
		if err := rows.Scan(&x.ID, &x.UserID, &x.Name, &syms, &cond, &mode, &created); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(syms), &x.Symbols); err != nil {
			return nil, fmt.Errorf("rule %s symbols: %w", x.ID, err)
		}
		x.Condition = json.RawMessage(cond)
		x.Mode = condition.Mode(mode)
		x.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
		c, err := condition.Parse(x.Condition)
		if err != nil {
			// A rule stored by an older version that no longer parses must not stop
			// every other rule from loading after a restart.
			slog.Warn("skipping stored rule that no longer parses", "rule", x.ID, "err", err)
			continue
		}
		x.Cond = c
		out = append(out, x)
	}
	return out, rows.Err()
}
