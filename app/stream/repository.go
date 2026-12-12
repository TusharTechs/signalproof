package stream

import (
	"context"
	"database/sql"

	"signalproof/app/alert"
	"signalproof/app/journal"
)

// Repository persists stream state: rule state and alerts through the journal,
// plus candle state of EVAL: symbols, which have no other source after a restart.
type Repository struct {
	db      *sql.DB
	journal *journal.Journal
}

// NewRepository builds a repository.
func NewRepository(db *sql.DB, j *journal.Journal) *Repository {
	return &Repository{db: db, journal: j}
}

type symbolRow struct {
	symbol string
	state  []byte
}

// Commit writes alerts, rule states and symbol snapshots in one transaction.
func (r *Repository) Commit(ctx context.Context, alerts []alert.Alert, states []journal.Entry, symbols []symbolRow) error {
	var extra func(*sql.Tx) error
	if len(symbols) > 0 {
		extra = func(tx *sql.Tx) error {
			for _, s := range symbols {
				if _, err := tx.ExecContext(ctx, `INSERT INTO symbol_state (symbol, state) VALUES (?, ?)
					ON CONFLICT(symbol) DO UPDATE SET state = excluded.state`, s.symbol, string(s.state)); err != nil {
					return err
				}
			}
			return nil
		}
	}
	return r.journal.Commit(ctx, alerts, states, extra)
}

// Symbols loads persisted symbol state.
func (r *Repository) Symbols(ctx context.Context) (map[string][]byte, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT symbol, state FROM symbol_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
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
