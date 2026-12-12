package rule

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"signalproof/app/condition"
)

// MaxSymbols bounds the fan-out of one rule.
const MaxSymbols = 200

// ValidationError is a client mistake; its message says what to fix.
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

func invalid(format string, a ...any) error { return &ValidationError{Msg: fmt.Sprintf(format, a...)} }

// Service validates and stores rules and tells watchers about changes.
type Service struct {
	repo     *Repository
	watchers []Watcher
	now      func() time.Time
}

// NewService builds a service.
func NewService(repo *Repository) *Service { return &Service{repo: repo, now: time.Now} }

// Watch registers a watcher; call before serving.
func (s *Service) Watch(w Watcher) { s.watchers = append(s.watchers, w) }

// Validate parses a request into a rule without storing it.
func Validate(userID string, req CreateRequest) (Rule, error) {
	if err := ValidateUserID(userID); err != nil {
		return Rule{}, err
	}
	if len(req.Symbols) == 0 {
		return Rule{}, invalid(`"symbols" must be a non-empty array of symbols, e.g. ["EUR/USD"]`)
	}
	if len(req.Symbols) > MaxSymbols {
		return Rule{}, invalid(`"symbols" has %d entries, at most %d are allowed per rule`, len(req.Symbols), MaxSymbols)
	}
	seen := map[string]bool{}
	syms := make([]string, 0, len(req.Symbols))
	for i, s := range req.Symbols {
		s = strings.TrimSpace(s)
		if s == "" || len(s) > 64 || strings.ContainsAny(s, ", \t\n") {
			return Rule{}, invalid(`symbols[%d]: %q is not a valid symbol, e.g. "AAPL", "EUR/USD", "EVAL:A"`, i, req.Symbols[i])
		}
		if !seen[s] {
			seen[s] = true
			syms = append(syms, s)
		}
	}
	cond, err := condition.Parse(req.Condition)
	if err != nil {
		return Rule{}, invalid("%s", err.Error())
	}
	name := strings.TrimSpace(req.Name)
	if len(name) > 200 {
		return Rule{}, invalid(`"name" is longer than 200 characters`)
	}
	if name == "" {
		name = "Untitled rule"
	}
	canon, err := json.Marshal(json.RawMessage(req.Condition))
	if err != nil {
		return Rule{}, invalid("condition: %s", err.Error())
	}
	return Rule{UserID: userID, Name: name, Symbols: syms, Condition: canon, Mode: cond.Mode, Cond: cond}, nil
}

// ValidateUserID checks the path parameter.
func ValidateUserID(userID string) error {
	if userID == "" || len(userID) > 128 {
		return invalid("user_id must be 1 to 128 characters")
	}
	return nil
}

// Create validates, stores and activates a rule.
func (s *Service) Create(ctx context.Context, userID string, req CreateRequest) (Rule, error) {
	r, err := Validate(userID, req)
	if err != nil {
		return Rule{}, err
	}
	r.ID = newID()
	r.CreatedAt = s.now().UTC()
	if err := s.repo.Insert(ctx, r); err != nil {
		return Rule{}, err
	}
	for _, w := range s.watchers {
		w.RuleAdded(r)
	}
	return r, nil
}

// List returns a user's rules.
func (s *Service) List(ctx context.Context, userID string) ([]Rule, error) {
	if err := ValidateUserID(userID); err != nil {
		return nil, err
	}
	return s.repo.List(ctx, userID)
}

// Get returns one rule.
func (s *Service) Get(ctx context.Context, userID, ruleID string) (Rule, error) {
	return s.repo.Get(ctx, userID, ruleID)
}

// Delete removes a rule and deactivates it.
func (s *Service) Delete(ctx context.Context, userID, ruleID string) error {
	r, err := s.repo.Get(ctx, userID, ruleID)
	if err != nil {
		return err
	}
	for _, w := range s.watchers {
		w.RuleRemoved(r)
	}
	return s.repo.Delete(ctx, userID, ruleID)
}

// All returns every stored rule.
func (s *Service) All(ctx context.Context) ([]Rule, error) { return s.repo.All(ctx) }

// Activate hands every stored rule to the watchers, at start-up.
func (s *Service) Activate(ctx context.Context) (int, error) {
	rs, err := s.repo.All(ctx)
	if err != nil {
		return 0, err
	}
	for _, r := range rs {
		for _, w := range s.watchers {
			w.RuleAdded(r)
		}
	}
	return len(rs), nil
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "r_" + hex.EncodeToString(b)
}
