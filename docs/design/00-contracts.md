# 00 — Shared contracts (binding for all module designs)

Source of truth for requirements: `docs/task.md` (levels 1–9) and `evals/`. This file fixes the
decisions every module must assume, the package ownership, and the seams between modules.
A module design that wants to break one of these must say so explicitly in its
"Conflicts with contracts" section instead of silently diverging.

## Settled decisions

| # | Decision | Why |
|---|---|---|
| D1 | **One engine goroutine, no symbol sharding.** All symbol state (candles, indicators, snapshots, rule bindings) is owned by a single loop fed by one input channel. Live WS ticks, `/eval/ticks` batches, rule add/remove and timer candle-closes are all messages into that loop. | Keeps `/eval/ticks` all-or-nothing trivial (validate whole batch, apply, one commit). Speed is not the constraint. |
| D2 | **One SQLite DB (WAL, `synchronous=NORMAL`), one writer goroutine** with group commit (~5–10 ms) for live traffic; `FlushNow` + wait for commit for `/eval/ticks` and rule CRUD. | `NORMAL` in WAL survives `kill -9` (only power loss can lose data). |
| D3 | **Exactly-once:** a `false→true` edge writes the alert row and `was_true=true` in the same transaction; `true→false` writes `was_true=false`. Unique key `(rule_id, symbol, triggered_at)` as a backstop. | Duplicate on a new live tick after a crash is otherwise possible. |
| D4 | **Three-valued evaluation (True / False / Unknown).** Indicator not yet warmed → Unknown. Kleene `all`/`any`. An Unknown result **leaves `was_true` unchanged** (no fire, no reset). A `field` path that does not exist → **False** (spec), which is different from Unknown (data not loaded yet). | Treating cold indicators as false resets rules → duplicate alerts after warm-up. |
| D5 | **`crosses_*` are pure functions of `(prev, cur)` per-symbol snapshots**, never state on AST nodes. Short-circuiting is therefore safe. After a restart, a live symbol's `prev` is Unknown until one fresh tick arrives; `EVAL:` symbols keep their persisted snapshot. | Stale per-node state on skipped branches causes false crossings. |
| D6 | **Warm-up depth 500 bars** per indicator series (MACD at ~100 missed 0.5% in ~23% of simulations; 250 was fine; 500 is still 1 credit). Same depth for every indicator. | One constant, one code path. |
| D7 | **Persist closed candles** (bounded ring, ≥500 per `(symbol, interval)` in use) and **rebuild indicators by replay** at boot. Do not checkpoint indicator internals. | Version-tolerant, same path as warm-up. |
| D8 | **Windowed indicators recompute O(P) on candle close**; recursive ones (ema/rsi/macd) keep O(1) running state rebuilt by replay. No running sums. | Avoids drift/cancellation; cost negligible at ≤1 close/min. |
| D9 | **Live candles close on wall-clock interval boundaries** (one timer per interval, all symbols); **`EVAL:` candles close when the first tick of the next interval arrives**. | Quiet symbols would otherwise blow the 1 s SLA. |
| D10 | **Credits:** one REST client for everything, minute-aligned token bucket at 610/min, priority lanes (1 interactive backtest/rule-create, 2 stream warm-up/gap backfill, 3 background daily/fundamentals/news/earnings), `singleflight` on `(endpoint, symbol, params)`. Batch requests do **not** save credits (1 credit per symbol). On `429`, sleep to the next minute boundary. | Total budget (~878k/day) is ample; burst starvation is the risk. |
| D11 | **WebSocket has its own pool, max 1,500 symbols.** Subscribe only symbols referenced by stream rules (refcounted); unsubscribe on last delete; creating a rule that would exceed the cap → `400` with a reason. `EVAL:` never subscribes. Resubscribe in batched messages on restart. | Spec "whole market" is bounded by the plan. |
| D12 | **Daily data from one `/time_series?interval=1day&outputsize=500` per symbol per trading day**; all daily indicators computed locally. Fundamentals fetched once per `(symbol, endpoint)`, cached ≤ 24 h with TTL staggered by `hash(symbol)`; caches persisted so restart costs 0 credits. | Level 7. |
| D13 | **Daily rules and stream rules share the same condition evaluator**; backtest feeds it daily candles. | Spec forbids a separate code path for eval ticks; same principle for evaluation. |

Open (decided by the module owner, but flag it): whether stream warm-up uses `1min` aggregation into
`5min` (500 × 5min = 2,500 × 1min bars, fits in one 5,000-bar call) while `1h` is fetched directly
(500 × 1h would need 30,000 × 1min bars — does not fit).

## Code conventions (from README)

`app/<domain>/{controller,service,repository,worker}`; `main.go` has no logic; run modes are cobra
commands; `gin.New()` with explicit middleware; `log/slog`; stdlib first; tests with `testing` only;
`go test -race`, `gofmt`, `golangci-lint` clean. Extensibility: **a new operand, operator, indicator
or data source is added in one place** (registries), but no speculative abstractions.

## Package ownership

| Package | Owner design doc | Contents |
|---|---|---|
| `internal/store` | 01-persistence | SQLite open/migrations, writer goroutine, `WriteOp` |
| `app/rule` | 01-persistence | rule CRUD controller/service/repository, validation entry point |
| `app/alert` | 01-persistence | alert query API, alert repository |
| `app/condition` | 02-calculation | AST types, JSON parse/validate, operand + operator registries, three-valued `Evaluate` |
| `app/indicator` | 02-calculation | indicator registry, incremental/recompute calculators, candle series |
| `app/backtest` | 02-calculation | daily evaluation over N trading days |
| `app/marketdata` | 03-data-queue | Twelve Data REST client + credit scheduler, WS manager, daily + fundamentals caches |
| `app/news` | 04-news-earnings | news polling, earnings, news-rule semantics |
| `app/engine` | 05-engine | the single loop: candle building, snapshots, dependency dispatch, edge detection, eval ticks, restart sequence |
| `app/ui` | later | — |

## Shared types (sketch; owners may refine names, not semantics)

```go
// app/marketdata (owner 03), imported by everyone
type Interval string // "1min","5min","1h","1day"
type Tick   struct { Symbol string; Price float64; At time.Time }
type Candle struct { Start time.Time; Open, High, Low, Close, Volume float64 }

// app/condition (owner 02)
type Tri int8 // False, True, Unknown
type IndicatorSpec struct { Name string; Interval Interval; Params map[string]float64 } // Key() canonical string
type Snapshot struct { Price float64; HasPrice bool; Indicators map[string]float64 /* by spec key; absent = Unknown */ }
type FieldSource interface { Field(symbol, path string) (v float64, ok bool, ready bool) } // !ok = missing path (False), !ready = Unknown
type Condition interface { Eval(prev, cur *Snapshot, fields FieldSource, symbol string) (Tri, Values) }
func Parse(raw json.RawMessage) (Condition, Deps, error) // Deps: needs price? which IndicatorSpecs? which field endpoints? 400 reason in error

// internal/store (owner 01)
type WriteOp struct { Transitions []StateTransition; Alerts []Alert; Candles []CandleRow; EvalState []EvalSymbolState; FlushNow bool; Done chan error }

// app/marketdata (owner 03)
type Priority int // Interactive, Warmup, Background
type Client interface {
    TimeSeries(ctx context.Context, p Priority, symbol string, iv Interval, outputsize int) ([]Candle, error)
    Endpoint(ctx context.Context, p Priority, endpoint, symbol string) (json.RawMessage, error) // fundamentals/earnings/news; cached per policy
}
type Stream interface { Acquire(symbol string) error; Release(symbol string); Ticks() <-chan Tick }

// app/engine (owner 05)
type Engine interface {
    ApplyEvalTicks(ctx context.Context, ticks []Tick) (accepted int, err error) // all-or-nothing, returns after commit
    AddRule(ctx context.Context, r rule.Rule) error
    RemoveRule(ctx context.Context, ruleID string) error
}
```

## Lead rulings — round 1 (after 01, 02, 05)

These override the module docs where they differ. Items marked **PENDING USER** are not final.

| # | Ruling | Resolves |
|---|---|---|
| L1 | `condition.ValidationError` lives in **02** (`app/condition`); `app/rule` reuses it. `condition` never imports `rule`. | 01 #6 |
| L2 | Classification: a rule is **daily** iff it references a `1day` indicator or a `field`; otherwise **stream**. Price-only rules are stream rules and are also backtestable. Mixing intraday indicators with daily operands → `400`. Daily rules on `EVAL:` symbols → `400`. | 02 #3/#11, 05 C2 |
| L3 | **Daily rules run on a schedule (user decision):** a background daily worker (`app/daily`, owner 02) runs at a fixed time per asset class after the new daily bar is out (crypto/forex shortly after 00:00 UTC; US stocks after the close, ET), refreshes data via 03, then evaluates **all** daily rules in one cross-sectional pass using `backtest` helpers with `(prev, cur)` = last two closed bars. It persists `was_true` + alert in one transaction via the writer (D3, L4). Not hosted in the engine loop. A fundamentals refresh alone does not trigger evaluation. ~~No evaluate-on-create.~~ **Changed 2026-12-21 (user decision):** a new rule is evaluated right after creation on the newest closed bar (`was_true`=false, so it fires if true), by the worker's own goroutine on the Warmup lane, then by the scheduled runs. `triggered_at` = candle date. | 02 #8 vs 05 C1 |
| L4 | Alert backstop key is **`(rule_id, symbol, fire_seq)`**, `fire_seq` a per-binding counter in `rule_state` incremented in the same transaction. `(rule_id, symbol, triggered_at)` is **not** unique (1 s WS timestamps, equal EVAL timestamps, and L3 can repeat a date). | 05 C3, D3 |
| L5 | **News rules (user decision):** a news rule fires one alert for every news item Twelve Data returns for a subscribed symbol, nothing more (no combination with price/indicator conditions). Event semantics, not edges: 04 owns a seen-set `(rule_id, symbol, item_id)` written in the same transaction as the alert. | 01 #9, 05 C1 |
| L6 | **Crash-only on commit failure:** the writer retries 3×, then exits; the supervisor restarts. 05 does not need an in-process EVAL rollback path (the restart loader covers it). | 01 #4 vs 05 C5 |
| L7 | `detected_at` is stamped by the **writer immediately before commit** (not in the loop), so a `since=` poller cannot miss a committed alert stamped earlier than its visibility. Latency cost ≤ group-commit window. | 01 #12 vs 05 C8 |
| L8 | Timezones: intraday bars are fetched and stored in **UTC**; daily bars carry the **exchange timezone** (dates are what matter). `TimeSeries` returns oldest-first and includes the in-progress bar. | 02 #6 vs 05 C9 (conflict) |
| L9 | Writer is one FIFO queue, no FKs from `alerts`/`rule_state` to `rules`; create = DB→engine (delete row on capacity error), delete = engine→DB. HTTP listens before boot finishes; engine-backed calls queue until the loop runs. | 01 #2/#7, 05 C4 |
| L10 | Accepted as proposed: live timer grace 250 ms (05 C11), `internal/httpx` owned by 01 (01 #5), no case folding (01 #8; changed 2026-12-21: an all-lowercase symbol is uppercased, mixed case is kept), DELETE → `200 {"rule_id","deleted":true}` (01 #13), EVAL limits (05 C10), persisted live candles used only on contiguous restore (05 C7). | — |
| L11 | **Daily indicators outside the six (user decision): fetch from the Twelve Data indicator endpoint** (1 credit per up to 120 symbols × indicator spec, cached per trading day; lane 1 for backtest, lane 3 for the scheduled run). The six local ones stay local, unless their settings are outside what the calculator supports. If some fetched indicator turns out hot enough to pressure the limit, implement it locally later — adding it to the indicator registry is the only change. Stream (intraday) rules still accept only the six. | 02 #4 |
| L12 | **PENDING VERIFICATION:** empty intervals produce no candle; check against the API that it also has no bar for an interval without ticks. | 05 C6 |
| L13 | **Organisers' Q&A (Dec 12):** the WebSocket timestamp is the *minute* a price belongs to; the *moment* is its arrival. `Tick.At` = arrival (triggered_at; latency is measured from it), `Tick.Minute` = feed minute (picks the candle). An event for a minute older than the newest seen corrects that closed candle's close: the engine rewrites the close, replays the series' indicators and re-evaluates close-driven rules; it does not change the latest price. `/eval/ticks` is **public** (README update: no token). Multi-line indicators default to the first line (`macd`, `upper_band`). Median live latency: 6 ms. | D9, level 5, README |

## Every module design doc must contain

1. Responsibilities and non-responsibilities.
2. Package layout (files) and the public API other modules call.
3. Data structures and complexity (time/space/credits) where relevant.
4. Failure and restart behaviour.
5. Which levels it enables and how we will test it (`testing` only; table tests; fakes, not mocks).
6. **Conflicts with contracts / decisions needing the lead** — explicit list, even if empty.
