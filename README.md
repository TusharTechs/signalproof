<p align="center">
  <img src="docs/banner.svg" alt="SignalProof: exactly-once market alerts on Twelve Data, in Go" width="100%">
</p>

<p align="center">
  <a href="https://github.com/TusharTechs/signalproof/actions/workflows/ci.yml"><img src="https://github.com/TusharTechs/signalproof/actions/workflows/ci.yml/badge.svg" alt="ci"></a>
  <img src="https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white" alt="Go 1.27">
  <img src="https://img.shields.io/badge/tests-123%20%C2%B7%2091%25%20coverage-2fd99a" alt="123 tests, 91% coverage">
  <img src="https://img.shields.io/badge/public%20evals-25%2F25-2fd99a" alt="public evals 25/25">
  <img src="https://img.shields.io/badge/MCP-2025--06--18-7c6cff" alt="MCP 2025-06-18">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license"></a>
</p>

| | |
| --- | --- |
| **Demo video** | [youtu.be/ufS8W-zMozY](https://youtu.be/ufS8W-zMozY) (2 min: live demo, architecture, `kill -9` on production, MCP agent) |
| **Live app** | [34-218-90-156.sslip.io](https://34-218-90-156.sslip.io) (UI: rule builder, live chart, backtests, alerts, agent panel) |
| **AI agents (MCP)** | `https://34-218-90-156.sslip.io/mcp`, one line: `claude mcp add --transport http signalproof https://34-218-90-156.sslip.io/mcp` |
| **API reference** | [`/openapi.json`](https://34-218-90-156.sslip.io/openapi.json) (OpenAPI 3.1; a test keeps it in step with every route) |
| **Live status** | [`/status`](https://34-218-90-156.sslip.io/status): credits per budget, tick latency p50/p99, rules, alerts |
| **Guide for LLMs** | [`/llms.txt`](https://34-218-90-156.sslip.io/llms.txt) |
| **Design** | [docs/DESIGN.md](docs/DESIGN.md): promises, decisions and the alternatives that lost, exactly-once crash point by crash point |
| **Download** | [Latest release](https://github.com/TusharTechs/signalproof/releases/latest): static binaries for Linux and macOS, no dependencies |

**Contents:** [Levels](#levels) · [Run it](#run-it) · [Architecture](#architecture) · [Project structure](#project-structure) ·
[Built with](#built-with) · [Duplicate alerts](#how-duplicate-alerts-are-prevented) · [Credits](#how-credits-are-spent) ·
[Rule semantics](#rule-semantics) · [Tests](#tests) · [Measurements](#measurements) · [Limitations](#limitations)

Traders (and their agents) describe market events as rules; the engine watches the
WebSocket stream and daily data and notifies each of them **exactly once per firing,
also across `kill -9`**.

**AI agents:** the engine is also an **MCP server**. Connect any agent with one line and manage alerts in plain words:

```bash
claude mcp add --transport http signalproof https://34-218-90-156.sslip.io/mcp
```

> "Alert me when ETH crosses 4,000 while its 5-minute RSI is under 40, and backtest an AAPL 20-day SMA crossover first."

The agent gets six tools (`create_alert_rule`, `backtest_rule`, `list_rules`, `delete_rule`, `get_alerts`,
`engine_status`), the whole rule grammar in the `initialize` instructions, and errors that name the exact path to
fix (`condition.all[1].op: unknown operator "above"`), so it corrects itself. Its calls stream live into the UI's
agent panel. Models without MCP read [`/llms.txt`](https://34-218-90-156.sslip.io/llms.txt).

**Design:** [docs/DESIGN.md](docs/DESIGN.md) has the promises, the decisions with the alternatives that lost, the
exactly-once argument crash point by crash point, and the trade-offs.

![SignalProof UI: live chart with rule levels, sparkline ticker, rule builder, alerts, AI-agent panel](docs/ui.jpg)

## Levels

| Level | Status | Evidence |
| --- | --- | --- |
| 1. Daily data | ✅ | public evals: validation 8/8, CRUD 5/5, daily 13/13 on the live deployment |
| 2. Stream | ✅ | public evals: stream 9/9 on the live deployment (WebSocket, no REST polling) |
| 3. Restart | ✅ | public evals: restart 3/3 after a real `kill -9` of the deployed process |
| 4. Indicators on the stream | ✅ | `signalproof verify-indicators`: sma, ema, rsi, macd, bbands, roc on 1min/5min/1h match the API to 0.0000% (output below) |
| 5. Stream at scale | ✅ | `signalproof loadtest`: 1,000 users, 30,000 rules, 2,000 symbols, exactly one alert per rule; tick evaluation p99 0.48 ms |
| 6. Fundamentals | ✅ | public evals: fundamentals 3/3 (`field` into `/earnings`, field vs field, ETF path missing) |
| 7. Thousands of instruments under load | ✅ | credit budget per clock minute, one cached series per symbol shared by all rules and users. `app/market/credits_test.go` bursts 600 symbol requests from 64 goroutines at a fake API with a per-window budget: zero 429s, never over budget; with a key whose real budget is smaller (shared key), 429s are waited out and no call fails. Not run against thousands of real symbols, to spare the shared feed |
| 8. News and earnings | ✅ | `{"news": {"contains": "dividend"}}` fires once per new headline about the symbol (`/press_releases`, polled once per symbol for all rules); earnings via `field` (any `/earnings` path) in backtests and live daily rules |
| 9. UI | ✅ | rule builder with templates and nested ALL/ANY groups; live price chart with each rule's levels and alert markers; sparkline ticker; backtest before saving with a timeline of firings; plain-English rule list; live alert feed with engine latency; live AI-agent activity |

Public eval run against the deployment (`python3 run_evals.py --url https://34-218-90-156.sslip.io`):

```
reachability 1/1 · validation 8/8 · crud 5/5 · daily 13/13 · fundamentals 3/3 · stream 9/9
Level 1 (Daily data): pass, 10/10 · Level 2 (Stream): pass, 15/15
detection latency: median 0.000 s, max 0.000 s (level 5 asks for under 1 s)
after kill -9: restart 3/3 · Level 3 (Restart): pass, 15/15
```

## Run it

```bash
cp .env.example .env               # put TWELVEDATA_API_KEY in it
go run . serve                     # http://localhost:8080
go test -race ./...                # 123 tests, 91% statement coverage across app/ (see "Tests" below)
go run . verify-indicators         # level 4: engine indicators vs the API
go run . loadtest --url http://localhost:8080 --users 1000 --rules 30 --symbols 2000
```

Deploy (any Linux arm64 host with SSH): `deploy/deploy.sh <ip>` builds a static binary, installs it as a
systemd service (`Restart=always`, so `kill -9` brings it back within a second) and puts Caddy in front with an
automatic Let's Encrypt certificate on `<ip>.sslip.io`. While the engine restarts, Caddy holds requests and
retries for up to 10 s, so a client never sees a `502` during a `kill -9` demo. A `Dockerfile` is included as well.

| Variable | Default | |
| --- | --- | --- |
| `TWELVEDATA_API_KEY` | | REST and WebSocket key |
| `CREDITS_PER_MINUTE` | `610` | credit budget of the whole engine |
| `PORT`, `DB_PATH` | `8080`, `data/signalproof.db` | |
| `EVAL_TOKEN` | empty | optional bearer token for `/eval/ticks`; empty = public, as the task asks |
| `LOG_LEVEL` | `info` | `debug` logs raw WebSocket messages |

## Architecture

```mermaid
flowchart LR
  subgraph TWELVE["Twelve Data"]
    WS["WebSocket<br/>quotes/price"]
    REST["REST<br/>time_series, indicators,<br/>fundamentals, press_releases"]
  end
  subgraph Clients
    UI["Web UI"]
    API["REST clients<br/>and graders"]
    AG["AI agents<br/>Claude Code, Cursor"]
  end
  subgraph CORE["SignalProof (one Go binary)"]
    HTTP["gin router<br/>rules, alerts, backtest,<br/>eval/ticks, status"]
    MCP["MCP server<br/>/mcp, 6 tools"]
    RULES["rule service<br/>condition tree"]
    ENG["stream engine<br/>N shards, candles,<br/>incremental indicators"]
    DW["daily worker<br/>and backtester"]
    NW["news worker"]
    CR["credit limiter<br/>budgets per minute"]
    J["journal<br/>alert + state,<br/>one transaction"]
  end
  DB[("SQLite<br/>WAL, fsync")]

  UI --> HTTP
  API --> HTTP
  AG --> MCP
  MCP --> RULES
  HTTP --> RULES
  RULES -- "watchers" --> ENG & DW & NW
  HTTP -- "EVAL ticks" --> ENG
  WS --> ENG
  CR --> REST
  ENG -- "warm-up" --> CR
  DW --> CR
  NW --> CR
  ENG & DW & NW --> J --> DB
  RULES --> DB
  HTTP -- "alert history" --> DB
```

A tick takes one path: the shard that owns the symbol updates its candles and indicators, evaluates only the rules
on that symbol, and commits the alerts **together with** the rules' new state before it publishes either. That one
transaction is why a `kill -9` at any moment can neither lose nor repeat an alert
([crash points](#how-duplicate-alerts-are-prevented)).

Layout follows `app/<domain>/{controller,service,repository,worker}`; `main.go` only calls cobra
(`serve`, `verify-indicators`, `loadtest`); `gin.New()` with an explicit middleware chain; `log/slog`; tests use
only `testing`.

| Package | Responsibility |
| --- | --- |
| `app/condition` | parse/validate rules into a tree, evaluate it; **operand and operator registries** |
| `app/indicator` | indicator specs; incremental sma, ema, rsi, macd, bbands, roc (**one registry**) |
| `app/market` | Twelve Data REST client with credit limiter, WebSocket stream with reconnect |
| `app/stream` | real-time engine: shards, candles from ticks, eval ticks endpoint |
| `app/daily` | cached daily data and fundamentals, backtests, live daily worker |
| `app/news` | news rules: one feed poll per symbol, one alert per new headline |
| `app/journal` | the one place where alerts are committed together with rule state |
| `app/rule`, `app/alert` | rules CRUD and alert history |
| `app/agent` | MCP server (`/mcp`, Streamable HTTP, stateless JSON-RPC), `/llms.txt`, agent activity feed |

**Extending.** A new operand is one parser in `condition/operand.go`'s `operandParsers`; a new operator is one
line in `condition/operator.go`; a new stream indicator is one factory in `indicator/stream.go`. Validation
messages, mode detection (stream vs daily) and evaluation pick them up without other changes.

## Project structure

```
signalproof/
├── main.go                 cobra entry point
├── cmd/                    serve · verify-indicators (level 4) · loadtest (level 5)
├── app/
│   ├── condition/          rule tree: operand and operator registries, evaluation, crossings
│   ├── indicator/          stream indicators (sma, ema, rsi, macd, bbands, roc) and the API's catalogue
│   ├── stream/             real-time engine: shards, candles from ticks, /eval/ticks, /history
│   ├── daily/              cached daily data and fundamentals, backtests, live daily worker
│   ├── news/               news rules on /press_releases
│   ├── market/             Twelve Data REST client, credit limiter, WebSocket with reconnect
│   ├── journal/            alerts and rule state committed in one transaction
│   ├── rule/  alert/       rules CRUD, alert history
│   ├── agent/              MCP server, llms.txt, agent activity feed
│   ├── server/             router, middleware, /status
│   ├── store/              SQLite: schema, migrations, durable settings
│   └── httpx/              JSON decoding and errors shared by controllers
├── web/                    the UI (one embedded page) and openapi.json
├── deploy/                 deploy.sh (systemd + Caddy, automatic HTTPS), service unit
├── docs/                   DESIGN.md, screenshot, logo
└── .github/workflows/      CI: gofmt, vet, go test -race
```

Each `app/<domain>` keeps the same shape, `controller` (HTTP), `service`, `repository` (SQLite) and `worker`
(background loop), and its tests sit next to it.

## Built with

| | |
| --- | --- |
| **Language and runtime** | Go 1.27, one static binary (`CGO_ENABLED=0`), about 19 MB |
| **HTTP** | [gin](https://github.com/gin-gonic/gin) with an explicit middleware chain; `log/slog` structured logs |
| **CLI** | [cobra](https://github.com/spf13/cobra): `serve`, `verify-indicators`, `loadtest` |
| **Storage** | SQLite through [modernc.org/sqlite](https://gitlab.com/cznic/sqlite) (pure Go), WAL with `synchronous=FULL` |
| **Market data** | Twelve Data WebSocket `quotes/price`; REST `time_series`, 102 technical indicators, `earnings`, `statistics` and other fundamentals, `press_releases` |
| **Streaming** | [gorilla/websocket](https://github.com/gorilla/websocket) with reconnect and resubscribe |
| **AI agents** | [Model Context Protocol](https://modelcontextprotocol.io) 2025-06-18, Streamable HTTP, written from the spec without an SDK |
| **UI** | one HTML page, no build step: canvas charts, SVG timelines, no framework |
| **Hosting** | AWS EC2 Graviton (t4g.small), systemd `Restart=always`, Caddy with Let's Encrypt |
| **Quality** | GitHub Actions (gofmt, vet, `go test -race`), golangci-lint, an independent reference model for the engine |

**AI tools.** SignalProof was built with [Claude Code](https://claude.com/claude-code) (Claude Opus 5.5) as the pair
programmer: design, implementation, tests, the HTTP fuzzer and the reference model, deployment and reviews. The AI
transcripts are submitted with the project, as the rules ask. The other direction matters too: SignalProof is
itself a tool for AI, so an agent such as Claude Code can create, backtest and manage alerts through
MCP (the one-line setup is at the top of this page).

## How rules are found for a tick

Symbols are hashed (FNV-1a) to `runtime.NumCPU()` shards. Each shard is a goroutine that **owns** its symbols:
latest price, candle series per interval, indicators, and the rules attached to that symbol. A tick is sent to
its symbol's shard and only that symbol's rules are evaluated, in arrival order, without locks. Different symbols
are processed in parallel. Rules are attached to symbols when created, so lookup is a map access; a tick never
scans unrelated rules. Memory is bounded: at most 1,000 closed candles per series, and only intervals some rule
uses are kept for live symbols.

`POST /eval/ticks` goes through the **same** `evaluate` function as WebSocket ticks (same candles, indicators,
rules, journal). The request is validated first (EVAL: prefix, timestamps in order per symbol, also against the
last stored tick) and only then applied, so a `400` applies nothing. The response is sent after every tick has
been evaluated and its alerts are committed. `EVAL:` symbols build candles from tick timestamps (a candle closes
on the first tick of the next interval) and their candle state is persisted, so they survive restarts too.

Stream indicators are computed on **closed** candles, incrementally (O(1) per candle for sma/ema/rsi/macd/roc),
and warmed up from `/time_series` (1,000 candles, one credit) when a rule first needs a series. A warm-up that
loses the race for credits (e.g. thousands of series right after a restart) retries with backoff until it succeeds.

## How duplicate alerts are prevented

```mermaid
sequenceDiagram
  autonumber
  participant T as Tick (WebSocket or /eval/ticks)
  participant S as Shard owning the symbol
  participant DB as SQLite (WAL, fsync)
  T->>S: price
  S->>S: update candles and indicators, evaluate the symbol's rules
  Note over S: rule goes false to true: gen++, alert_id = sha256(rule, symbol, gen)
  S->>DB: BEGIN, INSERT OR IGNORE alert, UPSERT rule state, COMMIT
  alt commit succeeded
    DB-->>S: durable
    S-->>T: acknowledged, alert visible to the API
  else commit failed
    S->>S: exit, systemd restarts it from the last commit
  end
  Note over S,DB: kill -9 before COMMIT: neither the alert nor the state exists, the next evaluation fires it.<br/>kill -9 after COMMIT: both exist, the reloaded state keeps the rule quiet.
```

- **Semantics:** each (rule, symbol) has a state `{active, gen, prev}`. A rule fires when the condition goes from
  false to true (`gen++`), and can fire again only after it was false. Crossings compare with the previous
  observation of the same comparison; no previous observation means no crossing. Every branch of `all`/`any` is
  evaluated (no short-circuit), so crossing state stays exact everywhere.
- **Exactly once across `kill -9`:** an alert and the state transition that produced it are written in **one
  SQLite transaction** (WAL, `synchronous=FULL`) before the tick is acknowledged. After a crash either both exist
  or neither does. On start the engine reloads rules and their states, so an always-true rule that already fired
  stays quiet.
- **Fail-stop:** if a commit ever fails, the process exits and systemd restarts it from the last commit, so rule
  state in memory never runs ahead of what is on disk.
- **Idempotent ids:** `alert_id = sha256(rule_id, symbol, gen)`, the primary key; a replay of the same firing
  collides with `INSERT OR IGNORE` instead of duplicating.
- News alerts use `alert_id = sha256(rule_id, symbol, news item id)`; the ids already seen are stored in the
  rule state in the same transaction, so a repeated poll or a restart cannot alert twice for one headline.
- Daily rules keep a cursor (last evaluated candle date) in the same state row, so a restart neither repeats nor
  skips a candle.

## How credits are spent

- Every REST call takes one credit from a **per-clock-minute budget** (`CREDITS_PER_MINUTE`, default 610). When the
  minute is spent, callers wait for the next minute. On `429` the limiter marks the minute as spent and the call
  waits for the next minute instead of retrying right away; a 429 delays a call, it never fails it.
- **Budgets per part of the engine** (`cmd/serve.go`), caps inside the key's total, shown in `/status`:

  | Budget | Cap per minute | Spends on |
  | --- | --- | --- |
  | `stream_warmups` | 50% (305) | one `/time_series` per live (symbol, interval) with indicator rules |
  | `daily_rules` | 40% (244) | daily series, indicators and fundamentals of live daily rules |
  | `news` | 10% (61) | one `/press_releases` per symbol per poll |
  | `backtests` | 30% (183) | backtests from the API and the UI |

  The caps add up to more than 100% on purpose: a part may use credits the others leave idle, but none can take
  more than its cap, so a burst of backtests never starves live warm-ups (tested in `app/market/credits_test.go`).
  A call is charged to its budget through its `context`, so shared caches stay shared.
- Daily data is cached per **symbol** and per **(symbol, indicator)**, shared by every rule and user:
  1,000 users with rules on AAPL cost one `/time_series` call per refresh, not 1,000. Daily series refresh every
  15 minutes (a new candle closes once a day); fundamentals every 6 hours ("no older than one day").
- One `/time_series` call (1 credit) warms up all stream indicators of a (symbol, interval).
- News: one `/press_releases` call per **symbol** per minute, shared by every news rule on it, and never more
  than 60 credits a minute (the poll interval stretches with the number of symbols).
- The stream itself is one WebSocket connection; subscriptions are reference-counted across rules.
- `/status` shows credits used this minute and in total.

## Rule semantics

- `price`: stream, the latest tick; daily, the close of the candle. Only closed daily candles count; the candle of
  the current day is dropped while open (crypto/forex: every UTC day; exchanges: until 16:00 exchange time).
- Any operand that uses `interval: "1day"` or a `field` makes a rule **daily**; otherwise it is a **stream** rule.
  Mixing 1day with intraday intervals is a `400`. Supported stream intervals: 1min, 5min, 15min, 30min, 1h, 2h,
  4h; anything else is a `400` with the list.
- A `1day` indicator can be any of the API's 102 enabled indicators. Name, `output` and parameters are checked
  when the rule is created against the API's own catalogue (`GET /technical_indicators`, embedded), so a typo is a
  `400` with a suggestion (`indicator "rsii" is not a Twelve Data indicator, did you mean "rsi"?`), not a rule that
  never fires.
- Multi-output indicators take an optional `"output"`: `macd` / `macd_signal` / `macd_hist`,
  `upper_band` / `middle_band` / `lower_band` (defaults: `macd`, `upper_band`).
- `field` reads `endpoint.path` from that endpoint's JSON; numbers index arrays. A missing path is unknown, and every
  comparison with an unknown value is false. Company reports (`earnings`, `income_statement`, ...) are treated as
  missing for ETFs, funds, crypto and forex, even though the API answers `/earnings?symbol=SPY` with rows.
- An interval with no ticks has no candle, for `EVAL:` and real symbols alike: like the API's `/time_series`, the
  engine does not invent a candle without a price. Indicators with too few candles (`EVAL:` symbols have no warm-up)
  have no value, and every comparison with them is false.
- A crossing compares with the symbol's **previous tick**, also when that tick arrived before the rule was created
  (a fresh rule's comparisons are seeded from the current values without firing).
- `{"news": {}}` (optionally `{"contains": "..."}`, case-insensitive on the headline) must be the whole condition:
  a headline is an event, not a level to combine with prices. It fires once per item published after the rule was
  created; `triggered_at` is the publication time and the alert carries `info: {title, source, news_id}`.
- Stream indicators accept only the parameters the engine computes (`time_period`, `fast_period`, ..., `sd`);
  an unknown one such as `period` is a `400` instead of silently using a default.
- `backtest?days=N` evaluates the last N closed candles per symbol with the same evaluator; the candle before the
  window seeds crossing state only. `POST /users/{id}/backtest` does the same for an unsaved rule (used by the UI).

## Tests

`go test -race ./...` runs offline in about 10 seconds; CI runs it with `gofmt` and `go vet` on every push.
123 test functions; coverage across `app/` (`go test -coverpkg=./app/... ./app/...`) is 91%. What is left is mostly
the database or network failing mid-call, where the code logs and returns the error.

**Checked against an independent model.** `TestEngineMatchesAReferenceModel` feeds random rules (`all`/`any` nested
to depth 4, all six operators) and random `EVAL:` ticks (integer prices, so ties are common; equal timestamps) to
the engine and to a 60-line model written from the task's rules, with a `kill -9` halfway and half the rules added
after it. The alerts must be identical: same rule, symbol and `triggered_at`, nothing missing, extra or repeated.
Six seeds, about 5,000 alerts per run. The same check over HTTP against a live server (12 seeds, about 17,000 alerts,
three with a real `kill -9`) also matched exactly.

| Package | What the tests prove |
| --- | --- |
| `condition` | firing on the edge, crossings, no short-circuit in `all`/`any`, unknown values, every operator at its boundary, nesting to depth 1000 (1001 refused), error paths into the tree, separate crossing state per comparison, news rules |
| `indicator` | each stream indicator against a reference implementation; ready after exactly its period; warm-up long enough for every indicator; RSI on one-way markets, flat bands, zero bases; every output name accepted and look-alikes (`signal`, `upper`) refused; spec parsing and stream validation messages; daily indicators checked against the API's catalogue |
| `stream` | identical alerts to an independent reference model over random rules and ticks, across a simulated `kill -9`; exactly once across simulated `kill -9`; crossing state across restart; all-or-nothing eval requests; indicators on closed candles; live warm-up, subscription and arrival-time `triggered_at`; candle corrections; fail-stop; every `/eval/ticks` error, timestamp formats and the token; `/history`; rules sharing an indicator until the last one goes; the last live rule releases its subscription and memory; warm-up retried after a 429, not after an unknown symbol |
| `daily` | all 16 public daily and fundamentals cases offline from recorded candles; the backtest endpoint and its errors; the live worker fires once, shares credits, checks new rules at once and forgets deleted ones; transient errors retried, missing data remembered; fundamentals paths; no company reports for ETFs, funds, crypto, forex; trading days across weekends |
| `news` | once per headline, the filter, one poll shared by all rules, no repeats after restart; a failing symbol does not hold up the others and catches up; no polling (no credits) once rules are deleted |
| `market` | REST error mapping, 429s waited out, key redaction, the credit budget under a 600-request burst, budget isolation, the WebSocket session (reconnect, resubscribe, refused symbols); indicator, news and fundamentals parsing |
| `journal`, `store` | alerts and state commit together or not at all; a replayed firing is not duplicated; no state for deleted rules; durable pragmas; migrating an older database; refusing a path or file that is not a database |
| `rule`, `alert`, `server` | validation and normalization; users see only their own rules and alerts; watchers and start-up activation; delete keeps alerts as history; a stored rule that no longer parses does not block the rest; `since`/`limit`; the real router and engine over HTTP, `/status`; `openapi.json` describes every route the server answers and nothing else |
| `agent` | MCP handshake and version negotiation, batches and notifications, JSON-RPC errors, no SSE stream, every tool against the real services, tool errors naming the path, bounded activity feed, `llms.txt` |

## Measurements

`verify-indicators` (Dec 12, closed candles; excerpt):

```
SYMBOL   INTERVAL  INDICATOR                 ENGINE        API           DIFF
BTC/USD  5min      rsi(5min,time_period=14)  63.609185     63.60919      0.0000%
BTC/USD  1h        macd(1h).macd_signal      56.983936     56.98394      0.0000%
EUR/USD  1min      bbands(1min).upper_band   1.0783731     1.078373      0.0000%
EUR/USD  1h        roc(1h,time_period=9)     -0.075059074  -0.075059074  0.0000%
worst difference over 48 checks (8 outputs of 6 indicators x 3 intervals x 2 symbols): 0.0000%
```

`loadtest` against a local engine (Apple M5, 10 cores, SQLite on SSD), all ticks via `POST /eval/ticks`, each
request evaluated and committed before the response:

| users | rules | symbols | ticks | throughput | request p99 | alerts | duplicates |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 300 | 3,000 | 500 | 20,000 | 118,000 ticks/s | 19 ms / 2,000 ticks | 3,000 / 3,000 | 0 |
| 1,000 | 30,000 | 2,000 | 60,000 | 26,500 ticks/s (≈400k rule checks/s) | 282 ms / 5,000 ticks | 30,000 / 30,000 | 0 |

Per-tick evaluation latency inside the engine (enqueue → evaluated → committed) is reported in `/status`; in the
30k-rule run it was p50 0.08 ms, p99 0.48 ms, with 154 MB RSS.

**Tick time and corrections** (as the organizers clarified). The Twelve Data WebSocket `timestamp` is the minute a
price belongs to, not the moment of the price: it decides the candle. The moment of the price is when the event
arrives, so a live alert's `triggered_at` is the arrival time and latency is measured from there to `detected_at`.
An event for a minute older than the latest one is a **correction of a closed candle's close**: the engine fixes
that candle (in every interval whose candle it closes), recomputes the indicators on it, and checks no rule, since
it is neither the latest price nor a candle-closing tick (`/status` → `engine.candles_corrected`). `EVAL:` ticks
keep their own exact timestamps. The engine evaluates and commits a tick in well under a millisecond after
receiving it (`/status` → `engine.tick_latency_p99_ms`).

## Limitations

- Without a replayable upstream, ticks that arrive while the process is down are not seen: crossings that happen
  entirely inside the outage are not detected. Crossing state of live symbols is persisted on every transition, so
  the first tick after a restart is compared with the last persisted observation.
- Live symbols' candles are rebuilt from `/time_series` after a restart (EVAL: symbols restore their candles from
  the database).
- News comes from `/press_releases` (the plan's news source); a headline is detected within about a minute of
  appearing there.
- SQLite is a single-node choice; the journal interface is where a Postgres implementation would go.
