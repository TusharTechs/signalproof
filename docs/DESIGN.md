# SignalProof: design

What the engine promises, the decisions behind it, the alternatives that lost, and what it does not do.
The README says how to run it and what was measured. This document says **why the code looks the way it does**.

## 1. Promises

1. **Exactly once.** One firing of a rule for a symbol is one alert: never lost, never repeated, also across
   `kill -9`.
2. **One evaluator.** Live WebSocket ticks, `POST /eval/ticks`, live daily rules and backtests all evaluate a rule
   with the same `condition.Evaluate`. A second code path would be a second set of bugs the reference never sees.
3. **A tick costs only its own symbol.** Work per tick depends on the rules of that symbol, not on the total number
   of rules, users or symbols.
4. **Credits are a budget, not a hope.** The engine never sends more than the key allows per clock minute, and no
   part of it can starve the others.
5. **Errors say what to fix.** Every `4xx` is `{"error": "<path>: <problem>, e.g. <example>"}`, so a person or an
   agent can correct the request without reading the code. `/openapi.json` describes every endpoint and the rule schema.

Non-goals: multi-node operation, authentication (the task asks for a public API), sub-millisecond durability on a
network disk, and replaying ticks missed while the process was down (Twelve Data has no replayable stream).

## 2. Shape of the system

```
                 ┌──────────────── rules API (gin) ────────────────┐
 WebSocket ──► market.Stream ──► stream.Engine ──► journal ──► SQLite (WAL, synchronous=FULL)
 POST /eval/ticks ─────────────►   N shards          ▲              ▲
                                                     │              │
 REST ─► market.Client ─► daily.Data ─► daily.Worker ┤    alerts API, UI, /status
   (credit budgets)          │      └─► daily.Backtester
                             └─► /press_releases ─► news.Worker ┘
```

| Package | Owns | Depends on |
| --- | --- | --- |
| `condition` | rule language: parse, validate, evaluate, per-(rule, symbol) state | `indicator` (specs only) |
| `indicator` | indicator specs; incremental stream indicators | nothing |
| `market` | Twelve Data REST client, credit limiter and budgets, WebSocket stream | `indicator` |
| `stream` | real-time engine: shards, candles, `/eval/ticks` | `condition`, `journal`, `market` |
| `daily` | daily data cache, backtests, live daily worker | `condition`, `journal`, `market` |
| `news` | news worker | `condition`, `journal`, `market` |
| `journal` | the one transaction that writes alerts with the state that produced them | `alert`, `condition` |
| `rule`, `alert` | CRUD and history over HTTP | `condition` |

Dependencies point one way: the rule language knows nothing about where data comes from, and the engines know
nothing about HTTP. Each domain follows `controller` / `service` / `repository` / `worker` where it has them.

## 3. Rules

**A rule is a tree, parsed once.** `condition.Parse` turns the JSON into `all` / `any` groups and comparisons,
resolves every operand, and rejects the request with the exact path of the problem
(`condition.all[1].any[0].op: unknown operator "between", expected one of: crosses_above, ...`).

**Mode is derived, never declared.** An operand with `interval: "1day"` or a `field` makes the rule *daily*
(checked on closed daily candles, backtestable); `{"news": {...}}` makes it a *news* rule; everything else is a
*stream* rule (checked on every tick). A rule that mixes 1day with intraday data has no single clock, so it is a
`400`, not a guess.

**Firing is an edge.** Each (rule, symbol) has `State{Active, Gen, Prev, Cursor, Seen}`. The rule fires when the
condition goes from false to true (`Gen++`) and can fire again only after it was false.

**Crossings compare with the previous observation of the same comparison.** `Prev` is kept per comparison node, and
`all` / `any` never short-circuit, so every branch's history stays exact even when another branch decides the
result. An unknown value (indicator still warming up, missing fundamentals path) makes its comparison false and
drops that comparison's history, so a crossing is never invented across a gap. A new rule's history is seeded from
the symbol's current values, because the task defines a crossing against the previous *tick*, not the previous tick
the rule happened to see.

**Values are recorded, constants are not.** An alert's `values` holds every non-constant operand at the moment of
firing, which is what a trader wants to see in a notification.

## 4. Extension points: one place each

| To add | Change | Picked up by |
| --- | --- | --- |
| an operand | one parser in `condition/operand.go` → `operandParsers` | validation, mode detection, evaluation, alert values |
| an operator | one entry in `condition/operator.go` → `operators` | validation messages list it automatically |
| a stream indicator | one factory in `indicator/stream.go` → `streamFactories`, its parameters in `streamParams` | stream engine, warm-up, validation |
| a daily indicator | nothing: any API indicator works through `/indicator` with the rule's parameters | |
| a fundamentals endpoint | nothing: `field` reads `endpoint.path` from any endpoint | |
| a data source | a worker that watches its mode (see `news`), commits through `journal` | rules API, alerts, UI |

## 5. Stream path (levels 2, 4, 5)

**Ownership instead of locks.** Symbols are hashed (FNV-1a) to `runtime.NumCPU()` shards. A shard is one goroutine
that owns its symbols completely: price, candle series, indicators, attached rules and their state. A tick is a
closure sent to its shard's channel. Within a symbol, ticks are processed in arrival order; different symbols run
in parallel. No mutex is taken on the hot path.

*Considered:* one global loop (simplest, but one core); a mutex per symbol (parallel, but every rule change and
status read contends with ticks). Sharding keeps the single-owner simplicity and uses every core.

**Rules are attached to symbols** when created or loaded, so finding the rules for a tick is one map access.
Deleting a rule detaches it inside the shard, in order with ticks, so no tick can evaluate a deleted rule.

**Candles from ticks, indicators on closed candles.** A candle closes on the first tick of the next interval, and
indicators (`sma`, `ema`, `rsi`, `macd`, `bbands`, `roc`) update once per closed candle in O(1) or O(period). One
indicator instance per (symbol, interval, name, parameters) serves every rule that reads it. A live series is
warmed up from `/time_series` (1,000 candles) the first time a rule needs it; a warm-up that loses the race for
credits retries with backoff. `verify-indicators` checks the result against the API's own indicator endpoints.

**`/eval/ticks` is the same path.** A request is validated completely first (prefix, order per symbol, also against
the last stored tick), then applied through the same `evaluate` function, then committed, then answered. A `400`
applies nothing.

**Memory is bounded**: at most 1,000 closed candles per series, only intervals some rule uses, a bounded channel per
shard (a full channel blocks the WebSocket reader, which is the backpressure).

**Tick time and corrections.** Twelve Data's WebSocket timestamp is the minute a price belongs to; it decides the
candle. The moment of the price is its arrival, so that is a live alert's `triggered_at`. An event for an older
minute corrects a closed candle's close: the engine fixes that candle, recomputes the series' indicators, and checks
no rule (it is not the latest price, and an indicator crosses only on the tick that closes its candle). `EVAL:`
ticks keep their own exact timestamps; their order per symbol is enforced, so they never need correcting.

## 6. Exactly once (levels 2, 3)

The argument has three parts, each enforced in one place:

1. **Atomicity** (`journal.Commit`). An alert and the state transition that produced it are written in one SQLite
   transaction (WAL, `synchronous=FULL`). After a crash, either both are on disk or neither is.
2. **Idempotence** (`alert.ID`). `alert_id = sha256(rule_id, symbol, gen)` (news: the news item id) is the primary
   key, inserted with `INSERT OR IGNORE`. Replaying a firing that already happened cannot create a second row.
3. **Fail-stop** (`stream.Engine.failStop`). If a commit fails, memory is ahead of disk, so the process exits and
   restarts from the last commit rather than running on with state that would be lost.

| Crash point | On disk | After restart |
| --- | --- | --- |
| before the commit | neither alert nor new state | the rule is still inactive; the next tick that satisfies it fires once |
| after the commit, before the HTTP answer | both | the rule is active and stays quiet; a retried `/eval/ticks` is rejected as out of order, or re-applied without firing again |
| during the commit | SQLite rolls the transaction back | as "before the commit" |

Daily rules keep a cursor (last evaluated candle) and news rules the ids already seen, both in the same state row,
so a restart neither repeats nor skips.

## 7. Restart (level 3)

On start the engine loads rule states and `EVAL:` symbol snapshots (candles and indicator inputs, which have no
other source), restores symbols into their shards, then attaches rules. Live symbols re-warm from `/time_series`
and resubscribe. systemd restarts the process 200 ms after a crash, and Caddy holds incoming requests for up to
10 s meanwhile, so a `kill -9` is invisible to clients except for latency.

Known gap: ticks that arrive while the process is down are not seen, so a crossing that starts and ends inside the
outage is missed. Without a replayable feed this cannot be fixed; it is documented, not hidden.

## 8. Daily path (levels 1, 6, 7)

**Closed candles only.** Today's candle is dropped while open: for exchanges until 16:00 exchange time, for crypto
and forex until the UTC day ends. The instrument type comes from the `/time_series` metadata.

**Shared cache.** One series per symbol and one per (symbol, indicator spec), shared by every rule and user, kept
until the next candle can close. Fundamentals are cached for 6 hours. Company-report endpoints count as missing for
ETFs, funds, crypto and forex, even though the API answers `/earnings?symbol=SPY` with rows.

**Backtest = live, replayed.** `backtest?days=N` runs the same evaluator over the last N closed candles; the candle
before the window only seeds crossing history, so a condition already true on day one does not fire.

## 9. News path (level 8)

There is no push channel for news, so the news worker polls `/press_releases` once per symbol for all news rules on
it. An item fires a rule once if it was published after the rule was created; the seen ids are committed with the
alerts. The poll interval stretches with the number of symbols to stay inside the news budget.

## 10. Credits (level 7)

- **Key total:** a per-clock-minute limiter (Twelve Data resets credits on the minute). When the minute is spent,
  callers wait for the next one. A `429` marks the minute as spent; it delays a call, it never fails it.
- **Budgets:** stream warm-ups 50%, daily rules 40%, news 10%, backtests 30% of the total, each a cap. A call is
  charged to its budget through its `context`, so caches stay shared across budgets. Caps add up to more than 100%
  on purpose: idle credits are usable, but no part can starve another.
- **Sharing:** credits grow with distinct symbols and indicator specs, not with rules or users.

## 10b. AI agents (MCP)

Traders increasingly delegate to agents, so the engine speaks the Model Context Protocol at `/mcp`: Streamable
HTTP, **stateless** JSON-RPC (every request stands alone, so no session table and nothing lost on restart).
Six tools map one-to-one onto the services the REST controllers call, so an agent's rule goes through the same
validation, journal and delivery as any other; there is no second code path to keep correct.

- The `initialize` instructions carry the whole rule grammar, so an agent writes valid rules without reading docs.
- Validation errors come back as tool results with `isError`, not protocol errors, naming the exact path
  (`condition.all[1].op`), so the model sees them and fixes its own rule in the next call.
- `backtest_rule` takes a draft, so an agent can show "this would have fired 4 times last month" before saving.
- Each call is kept in a 50-entry ring and shown in the UI, so a human sees what their agent did.
- `/llms.txt` gives models without MCP the same guide over plain HTTP.

Rejected: an SSE stream of alerts over MCP. Clients handle server-initiated messages unevenly, and polling
`get_alerts?since=` is exactly as exactly-once as the REST feed.

## 11. Storage

SQLite through the pure-Go `modernc.org/sqlite` (static binary, no CGO), WAL with `synchronous=FULL`, one writer
connection. A tick's commit is a single small transaction; at 30,000 rules the engine sustained 26,500 ticks/s
with every request committed before its answer. The `journal` and repositories are the seam where Postgres would go
if the engine ever needed more than one node.

## 12. Testing

| Layer | What is proven |
| --- | --- |
| `condition` | edge firing, crossings, no short-circuit, unknown values, validation paths, news rules |
| `indicator` | every stream indicator against a reference implementation; RSI against its textbook value |
| `stream` | exactly once across simulated `kill -9`, crossing state across restart, all-or-nothing eval requests, closed-candle indicators, fail-stop, 200 rules on one symbol |
| `daily` | every public daily and fundamentals case offline from recorded candles; worker fires once and shares credits |
| `news` | once per item, filter, shared polls, no repeats after restart |
| `market` | REST error mapping, key redaction, 429 handling, credit budget under a burst, budget isolation, WebSocket session |
| `server` | the real router and engine over HTTP: CRUD, eval ticks, alerts, isolation, every error is `{"error"}` with a reason |
| outside `go test` | public evals on the deployment, real `kill -9`, `verify-indicators` against the API, `loadtest` at 30,000 rules |

## 13. If there were another week

- A second node: shard symbols across processes by the same hash, with Postgres behind the journal.
- Reconcile live candles with the API's candle after each close, for exact parity on thin markets.
- Push alerts to clients (Server-Sent Events) instead of polling, and webhooks per user.
