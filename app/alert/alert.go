// Package alert owns alert history: the model, reads and the HTTP endpoint.
// Alerts are written by the engines together with the rule state that produced them.
package alert

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// TimeLayout is RFC 3339 in UTC with milliseconds, e.g. 2026-12-12T15:00:00.480Z.
const TimeLayout = "2006-01-02T15:04:05.000Z"

// Alert is one firing of a rule for one symbol.
type Alert struct {
	AlertID     string             `json:"alert_id"`
	RuleID      string             `json:"rule_id"`
	UserID      string             `json:"-"`
	RuleName    string             `json:"rule_name,omitempty"`
	Symbol      string             `json:"symbol"`
	TriggeredAt time.Time          `json:"-"`
	ReceivedAt  time.Time          `json:"-"` // stream: when the engine received the tick
	DetectedAt  time.Time          `json:"-"`
	Values      map[string]float64 `json:"values"`
	Info        map[string]string  `json:"info,omitempty"` // news: title, source, news_id
}

// MarshalJSON formats times in UTC with milliseconds.
func (a Alert) MarshalJSON() ([]byte, error) {
	type plain Alert
	var received string
	if !a.ReceivedAt.IsZero() {
		received = a.ReceivedAt.UTC().Format(TimeLayout)
	}
	return json.Marshal(struct {
		plain
		TriggeredAt string `json:"triggered_at"`
		ReceivedAt  string `json:"received_at,omitempty"`
		DetectedAt  string `json:"detected_at"`
	}{plain(a), a.TriggeredAt.UTC().Format(TimeLayout), received, a.DetectedAt.UTC().Format(TimeLayout)})
}

// ID is deterministic: the n-th firing of a rule for a symbol always has the same id,
// so a replayed firing collides on the primary key instead of duplicating.
func ID(ruleID, symbol string, gen int64) string {
	h := sha256.Sum256([]byte(ruleID + "\x00" + symbol + "\x00" + strconv.FormatInt(gen, 10)))
	return "a_" + hex.EncodeToString(h[:10])
}

// Insert writes alerts inside the caller's transaction; an existing id is ignored.
func Insert(ctx context.Context, tx *sql.Tx, alerts []Alert) error {
	if len(alerts) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO alerts (alert_id, rule_id, user_id, symbol, triggered_at, received_at, detected_at, vals, info) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, a := range alerts {
		if a.Values == nil {
			a.Values = map[string]float64{}
		}
		vals, err := json.Marshal(a.Values)
		if err != nil {
			return err
		}
		info := ""
		if len(a.Info) > 0 {
			b, err := json.Marshal(a.Info)
			if err != nil {
				return err
			}
			info = string(b)
		}
		received := ""
		if !a.ReceivedAt.IsZero() {
			received = a.ReceivedAt.UTC().Format(TimeLayout)
		}
		if _, err := stmt.ExecContext(ctx, a.AlertID, a.RuleID, a.UserID, a.Symbol,
			a.TriggeredAt.UTC().Format(TimeLayout), received, a.DetectedAt.UTC().Format(TimeLayout), string(vals), info); err != nil {
			return fmt.Errorf("insert alert %s: %w", a.AlertID, err)
		}
	}
	return nil
}

// Repository reads alert history.
type Repository struct{ db *sql.DB }

// NewRepository builds a repository.
func NewRepository(db *sql.DB) *Repository { return &Repository{db: db} }

// List returns a user's alerts detected at or after since, oldest first.
func (r *Repository) List(ctx context.Context, userID string, since time.Time, limit int) ([]Alert, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT a.alert_id, a.rule_id, a.symbol, a.triggered_at, a.received_at, a.detected_at, a.vals, a.info, COALESCE(r.name, '')
		FROM alerts a LEFT JOIN rules r ON r.rule_id = a.rule_id
		WHERE a.user_id = ? AND a.detected_at >= ?
		ORDER BY a.detected_at, a.triggered_at, a.alert_id LIMIT ?`,
		userID, since.UTC().Format(TimeLayout), limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []Alert{}
	for rows.Next() {
		var a Alert
		var trig, recv, det, vals, info string
		if err := rows.Scan(&a.AlertID, &a.RuleID, &a.Symbol, &trig, &recv, &det, &vals, &info, &a.RuleName); err != nil {
			return nil, err
		}
		a.UserID = userID
		a.TriggeredAt, _ = time.Parse(time.RFC3339Nano, trig)
		a.DetectedAt, _ = time.Parse(time.RFC3339Nano, det)
		if recv != "" {
			a.ReceivedAt, _ = time.Parse(time.RFC3339Nano, recv)
		}
		_ = json.Unmarshal([]byte(vals), &a.Values)
		if info != "" {
			_ = json.Unmarshal([]byte(info), &a.Info)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// Count returns the number of stored alerts.
func (r *Repository) Count(ctx context.Context) (int64, error) {
	var n int64
	err := r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM alerts`).Scan(&n)
	return n, err
}

// ParseSince accepts RFC 3339, a date, or unix seconds/milliseconds. Empty means the beginning.
func ParseSince(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		if f > 1e11 {
			return time.UnixMilli(int64(f)).UTC(), nil
		}
		return time.UnixMilli(int64(f * 1000)).UTC(), nil
	}
	for _, l := range []string{time.RFC3339Nano, time.DateOnly} {
		if t, err := time.Parse(l, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("since=%q is not a time: use RFC 3339 like 2026-12-12T15:00:00Z or unix seconds", s)
}
