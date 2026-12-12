package agent

import "strings"

// llmsTxt is a plain-text guide for language models (https://llmstxt.org).
func llmsTxt(base string) string {
	return strings.ReplaceAll(`# SignalProof

> Real-time market alert engine on Twelve Data. Describe a market event as a rule; the engine watches the
> WebSocket stream and daily data and records exactly one alert per firing, also across restarts.

## Connect an agent (MCP)

- Endpoint: {base}/mcp (Streamable HTTP, stateless JSON-RPC, protocol 2025-06-18)
- Claude Code: claude mcp add --transport http signalproof {base}/mcp
- Tools: create_alert_rule, backtest_rule, list_rules, delete_rule, get_alerts, engine_status

## REST

- OpenAPI: {base}/openapi.json
- POST {base}/users/{user_id}/rules  body {"name", "symbols": [...], "condition": {...}} -> 201 {"rule_id", "mode", "rule"}
- GET  {base}/users/{user_id}/rules
- DELETE {base}/users/{user_id}/rules/{rule_id}
- GET  {base}/users/{user_id}/alerts?since=RFC3339
- GET  {base}/users/{user_id}/rules/{rule_id}/backtest?days=30   (daily rules)
- POST {base}/users/{user_id}/backtest?days=30   (backtest a draft rule without saving it)
- GET  {base}/status   (live prices, latency, credits)
- Every 4xx is {"error": "<path>: <what to fix>"}

## Rule conditions

- {"all": [...]} | {"any": [...]} | {"left": operand, "op": op, "right": operand}, nested to any depth
- op: gt gte lt lte crosses_above crosses_below
- operand: {"value": 1.085} | {"price": {}} | {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}} | {"field": "earnings.earnings.0.surprise_prc"}
- {"news": {"contains": "dividend"}} as the whole condition: once per new headline
- interval 1day or a field = daily rule (closed daily candles, backtestable); otherwise every tick

## Examples

- "Tell me when EUR/USD breaks 1.085 while 5-minute RSI is under 40":
  {"symbols": ["EUR/USD"], "condition": {"all": [{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}, {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}]}}
- "When AAPL closes above its 20-day average":
  {"symbols": ["AAPL"], "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}}}
- "Any dividend news on MSFT":
  {"symbols": ["MSFT"], "condition": {"news": {"contains": "dividend"}}}
`, "{base}", base)
}
