package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"signalproof/app/alert"
	"signalproof/app/rule"
)

// tool is one MCP tool: its schema for the agent and the function that runs it.
type tool struct {
	Name        string         `json:"name"`
	Title       string         `json:"title"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	Annotations map[string]any `json:"annotations,omitempty"`
	run         func(ctx context.Context, args json.RawMessage) (out any, summary string, err error)
}

// instructions are sent on initialize: everything an agent needs to write rules.
const instructions = `SignalProof is a real-time market alert engine on Twelve Data. Each user (any user_id string) has rules; a rule fires once when its condition becomes true and again only after it was false, and every firing is stored exactly once as an alert.

Rule condition grammar (JSON):
- group: {"all": [cond, ...]} (AND) or {"any": [cond, ...]} (OR), nested to any depth
- comparison: {"left": operand, "op": op, "right": operand}
- op: gt, gte, lt, lte, crosses_above, crosses_below (a crossing is true only on the tick or candle where it happens)
- operands: {"value": 1.085} | {"price": {}} | {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}} | {"field": "earnings.earnings.0.surprise_prc"}
  - stream indicators: sma, ema, rsi, macd (output: macd | macd_signal | macd_hist), bbands (output: upper_band | middle_band | lower_band), roc; intervals 1min, 5min, 15min, 30min, 1h, 2h, 4h
  - interval "1day" (any Twelve Data indicator) or a "field" makes the rule a daily rule, checked on each closed daily candle and backtestable; do not mix 1day with intraday intervals
- news: {"news": {}} or {"news": {"contains": "dividend"}} as the whole condition fires once per new headline about the symbol

Symbols: "EUR/USD", "BTC/USD", "AAPL", ... On weekends only crypto and forex trade.
Workflow: draft the rule from the user's words, call backtest_rule for daily rules to show what would have fired, then create_alert_rule. Errors name the exact path to fix, e.g. condition.all[1].op.`

func obj(props map[string]any, required ...string) map[string]any {
	s := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

var (
	userProp      = map[string]any{"type": "string", "description": "the trader's id; rules and alerts are per user", "minLength": 1, "maxLength": 128}
	symbolsProp   = map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "minItems": 1, "maxItems": 200, "description": `e.g. ["EUR/USD"] or ["AAPL","MSFT"]`}
	conditionProp = map[string]any{"type": "object", "description": `rule condition, see the server instructions; e.g. {"all": [{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}, {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}]}`}
	daysProp      = map[string]any{"type": "integer", "minimum": 1, "maximum": 365, "default": 30, "description": "trading days to replay"}
)

func (s *Server) toolset() []tool {
	return []tool{
		{
			Name:        "create_alert_rule",
			Title:       "Create an alert rule",
			Description: "Create a rule that alerts the user when its condition becomes true on any of its symbols. Returns the stored rule with its id and mode (stream: every tick; daily: each closed daily candle; news: each new headline).",
			InputSchema: obj(map[string]any{"user_id": userProp, "name": map[string]any{"type": "string", "maxLength": 200, "description": "short human name, e.g. \"BTC breaks 100k\""}, "symbols": symbolsProp, "condition": conditionProp}, "user_id", "symbols", "condition"),
			Annotations: map[string]any{"readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false},
			run: func(ctx context.Context, args json.RawMessage) (any, string, error) {
				var a struct {
					UserID string `json:"user_id"`
					rule.CreateRequest
				}
				if err := json.Unmarshal(args, &a); err != nil {
					return nil, "", &toolError{"arguments: " + err.Error()}
				}
				r, err := s.rules.Create(ctx, a.UserID, a.CreateRequest)
				if err != nil {
					return nil, "", err
				}
				return map[string]any{"rule_id": r.ID, "mode": r.Mode, "rule": r}, fmt.Sprintf("created %q on %s", r.Name, strings.Join(r.Symbols, ", ")), nil
			},
		},
		{
			Name:        "backtest_rule",
			Title:       "Backtest a rule",
			Description: "Replay a daily rule over the last N closed daily candles and return what would have fired, without saving anything. Pass either rule_id (a stored rule) or symbols + condition (a draft). Only daily rules (interval 1day or field) can be backtested.",
			InputSchema: obj(map[string]any{"user_id": userProp, "rule_id": map[string]any{"type": "string"}, "symbols": symbolsProp, "condition": conditionProp, "days": daysProp}, "user_id"),
			Annotations: map[string]any{"readOnlyHint": true, "openWorldHint": true},
			run: func(ctx context.Context, args json.RawMessage) (any, string, error) {
				var a struct {
					UserID string `json:"user_id"`
					RuleID string `json:"rule_id"`
					Days   int    `json:"days"`
					rule.CreateRequest
				}
				if err := json.Unmarshal(args, &a); err != nil {
					return nil, "", &toolError{"arguments: " + err.Error()}
				}
				if a.Days == 0 {
					a.Days = 30
				}
				var r rule.Rule
				var err error
				if a.RuleID != "" {
					r, err = s.rules.Get(ctx, a.UserID, a.RuleID)
				} else {
					r, err = rule.Validate(a.UserID, a.CreateRequest)
				}
				if err != nil {
					return nil, "", err
				}
				res, err := s.backtest.Run(ctx, r, a.Days)
				if err != nil {
					return nil, "", err
				}
				return res, fmt.Sprintf("backtested %d days on %s: %d alerts", a.Days, strings.Join(r.Symbols, ", "), len(res.Alerts)), nil
			},
		},
		{
			Name:        "list_rules",
			Title:       "List a user's rules",
			Description: "List every alert rule of the user with its id, symbols, condition and mode.",
			InputSchema: obj(map[string]any{"user_id": userProp}, "user_id"),
			Annotations: map[string]any{"readOnlyHint": true},
			run: func(ctx context.Context, args json.RawMessage) (any, string, error) {
				var a struct {
					UserID string `json:"user_id"`
				}
				_ = json.Unmarshal(args, &a)
				if err := rule.ValidateUserID(a.UserID); err != nil {
					return nil, "", err
				}
				rs, err := s.rules.List(ctx, a.UserID)
				if err != nil {
					return nil, "", err
				}
				return map[string]any{"rules": rs}, fmt.Sprintf("listed %d rules", len(rs)), nil
			},
		},
		{
			Name:        "delete_rule",
			Title:       "Delete a rule",
			Description: "Delete one of the user's rules. Its alert history stays.",
			InputSchema: obj(map[string]any{"user_id": userProp, "rule_id": map[string]any{"type": "string"}}, "user_id", "rule_id"),
			Annotations: map[string]any{"readOnlyHint": false, "destructiveHint": true, "idempotentHint": true},
			run: func(ctx context.Context, args json.RawMessage) (any, string, error) {
				var a struct {
					UserID string `json:"user_id"`
					RuleID string `json:"rule_id"`
				}
				_ = json.Unmarshal(args, &a)
				if err := s.rules.Delete(ctx, a.UserID, a.RuleID); err != nil {
					if err == rule.ErrNotFound {
						return nil, "", &toolError{fmt.Sprintf("rule %q not found for user %q; list_rules shows the ids", a.RuleID, a.UserID)}
					}
					return nil, "", err
				}
				return map[string]any{"deleted": a.RuleID}, "deleted " + a.RuleID, nil
			},
		},
		{
			Name:        "get_alerts",
			Title:       "Get a user's alerts",
			Description: "Alerts of the user, oldest first: which rule fired on which symbol, when (triggered_at), and the operand values at that moment. Use since (RFC 3339) to get only new ones.",
			InputSchema: obj(map[string]any{"user_id": userProp, "since": map[string]any{"type": "string", "description": "RFC 3339, e.g. 2026-12-12T15:00:00Z"}, "limit": map[string]any{"type": "integer", "minimum": 1, "maximum": 1000, "default": 100}}, "user_id"),
			Annotations: map[string]any{"readOnlyHint": true},
			run: func(ctx context.Context, args json.RawMessage) (any, string, error) {
				var a struct {
					UserID string `json:"user_id"`
					Since  string `json:"since"`
					Limit  int    `json:"limit"`
				}
				_ = json.Unmarshal(args, &a)
				if err := rule.ValidateUserID(a.UserID); err != nil {
					return nil, "", err
				}
				since, err := alert.ParseSince(a.Since)
				if err != nil {
					return nil, "", &toolError{err.Error()}
				}
				if a.Limit <= 0 || a.Limit > 1000 {
					a.Limit = 100
				}
				as, err := s.alerts.List(ctx, a.UserID, since, a.Limit)
				if err != nil {
					return nil, "", err
				}
				return map[string]any{"alerts": as}, fmt.Sprintf("read %d alerts", len(as)), nil
			},
		},
		{
			Name:        "engine_status",
			Title:       "Engine status and live prices",
			Description: "Live state of the engine: stream connection, latest prices of watched symbols, tick latency, credits used this minute per budget, rule and alert counts.",
			InputSchema: obj(map[string]any{}),
			Annotations: map[string]any{"readOnlyHint": true},
			run: func(ctx context.Context, _ json.RawMessage) (any, string, error) {
				return s.status(ctx), "read engine status at " + time.Now().UTC().Format("15:04:05"), nil
			},
		},
	}
}
