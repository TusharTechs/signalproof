// Package rule owns rule creation, validation, listing and deletion.
package rule

import (
	"encoding/json"
	"time"

	"signalproof/app/condition"
)

// Rule is a user's alert rule.
type Rule struct {
	ID        string               `json:"rule_id"`
	UserID    string               `json:"user_id"`
	Name      string               `json:"name"`
	Symbols   []string             `json:"symbols"`
	Condition json.RawMessage      `json:"condition"`
	Mode      condition.Mode       `json:"mode"`
	CreatedAt time.Time            `json:"created_at"`
	Cond      *condition.Condition `json:"-"`
}

// CreateRequest is the body of POST /users/{user_id}/rules.
type CreateRequest struct {
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

// Watcher is notified after a rule is stored or removed, e.g. the stream engine.
type Watcher interface {
	RuleAdded(r Rule)
	RuleRemoved(r Rule)
}
