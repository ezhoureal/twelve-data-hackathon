# Alert engine

A Go alert engine for traders. Each user describes market events as rules, the engine watches the Twelve Data
stream and daily data, and it notifies every user exactly once per event. One process serves the API, the
trader UI and the `/eval/ticks` endpoint. The task statement is in [docs/task.md](docs/task.md).

- **Public URL:** https://16-192-218-24.sslip.io/
- **Machine-readable API:** `GET /openapi.json` (OpenAPI 3.1, rule schema included)
- **UI:** `GET /` on the same host

## Running it

Go 1.27 and a Twelve Data key. Node and npm are needed only to rebuild the UI.

```bash
export TWELVEDATA_API_KEY=...
go build -o bin/alertengine .
bin/alertengine serve
```

| Flag | Env | Default | |
| --- | --- | --- | --- |
| `--addr` | `ADDR` | `:8080` | HTTP listen address |
| `--db` | `DB_PATH` | `engine.db` | SQLite database (WAL); all state lives here |
| `--ui-dir` | `UI_DIR` | `app/ui/dist` | built UI served at `/`; empty disables it |

Build the UI once before serving it:

```bash
cd app/ui && npm ci && npm run build
```

Checks:

```bash
go test -race ./...
gofmt -l . && go vet ./...
python3 evals/run_evals.py --url http://localhost:8080
```

The engine is crash-only: run it under a supervisor that restarts it (systemd, Docker `restart: always`).
After `kill -9` it restores rules, rule states, candles and `EVAL:` state from SQLite.

## Levels

All nine levels are implemented. The public evals pass in full against a local build: validation 8/8, CRUD
5/5, daily 13/13, fundamentals 3/3, stream 9/9, restart 3/3 (median detection latency 5 ms).

| Level | Status | Notes |
| --- | --- | --- |
| 1. Daily data | done | `all`/`any` nested to any depth, all six operators, `backtest?days=N` |
| 2. Stream | done | WebSocket ticks, one alert per crossing |
| 3. Restart | done | stream live again a few seconds after `kill -9`; no repeated alerts |
| 4. Indicators on the stream | done | `sma`, `ema`, `rsi`, `macd`, `bbands`, `roc` from our own candles, warmed up from `/time_series`; matched the API to about 5e-6 on 1min, 5min, 1h and 1day |
| 5. Stream at scale | done | a tick only touches its own symbol's rules; 224 ns per tick with 5,000 rules over 1,500 symbols |
| 6. Fundamentals | done | `field` into any endpoint, array indexes, field vs field |
| 7. Thousands of instruments | done | one credit scheduler, priority lanes, `429` waits for the next minute |
| 8. News and earnings | done | `field` into `/earnings`; news rules fire once per item |
| 9. UI | done | React desk: signals, active rules, rule builder, candle charts with alert markers ([app/ui](app/ui/README.md)) |

## Rules

Rules follow the task's schema. Where the task left a choice, the engine does this:

- **Stream or daily.** A rule that uses a `1day` indicator or a `field` is a daily rule; everything else is a
  stream rule. A price-only rule is a stream rule and can also be backtested.
- **Mixing is rejected.** A rule that mixes `1min`/`5min`/`1h` indicators with `1day` indicators or `field`
  returns `400` with a reason, because the two have no common clock. Daily rules on `EVAL:` symbols also
  return `400`.
- **Indicators.** Stream rules accept the six local indicators on `1min`, `5min` and `1h`.
  Daily rules accept every Twelve Data indicator ([catalogue](app/indicator/catalog.json)) with its own
  parameters. The six are computed locally; other indicators, and settings the local ones don't cover
  (`sma` over 500 days, `bbands` with `ma_type: "EMA"`), are fetched from the API endpoint. Unknown names,
  parameters and outputs return `400`, because the API silently ignores them. Without `output` a rule uses
  the first line of the response.
- **Symbols.** An all-lowercase symbol is uppercased (`eur/usd`); mixed case is kept, because some real
  symbols use it (`SUPERf/USD`). `EVAL:` names are case-sensitive.
- **New daily rules.** A new daily rule is evaluated right away on the newest closed candle, so it fires at
  once if it is already true, then again only after a daily pass has seen it false.
- **Alerts.** `/alerts` returns every matching alert unless you pass `limit`.
- **News.** A news rule is `{"name": "...", "symbols": ["AAPL"], "condition": {"news": {}}}`. It fires one
  alert per new item from `/press_releases` (Twelve Data's `/news` returns 404 on this plan) and can't be
  combined with comparisons.
- **Missing data.** A `field` path that doesn't exist for a symbol makes every comparison with it false, as the
  task says. A value that simply isn't loaded yet (an indicator still warming up) is *unknown*: on live
  symbols an unknown rule neither fires nor resets, so a cold indicator after a restart can't cause a repeat.
  `EVAL:` symbols have no warm-up, so there unknown counts as false.
- **Validation.** Every `400` names the exact path and what to fix, for example
  `condition.all[1].left.indicator.interval: unsupported interval "2min"; supported: 1min, 5min, 1h, 1day`.

## How rules are found for a tick

All stream state is owned by one engine goroutine. WebSocket ticks, `/eval/ticks` batches, rule changes and
candle-close timers are messages to it, so there are no locks on the hot path.

1. The engine keeps a map from symbol to that symbol's state: its candles, indicator calculators, the
   previous and current snapshot, and the rules bound to it.
2. Each symbol holds two lists of bindings (a binding is one rule on one symbol):
   - `onPrice`: rules that use `price`, contain a crossing, or have no indicators. They are checked on every
     tick.
   - `onClose[interval]`: rules that read indicators of that interval. They are checked when a candle of that
     interval closes, because indicators only change then.
3. A tick looks up its symbol (one map read), updates the open candles, closes any finished ones, updates
   the indicators incrementally, and evaluates only the bindings in those lists, each at most once.

A tick never touches another symbol's rules, so its cost depends on the rules for that symbol, not the total
number. Live candles close on wall-clock boundaries (with a 250 ms grace for late ticks) so quiet symbols
still close on time; `EVAL:` candles close when the first tick of the next interval arrives, as the task
asks. `/eval/ticks` goes through exactly the same code as WebSocket ticks.

Memory is bounded: at most 1,500 live symbols (the WebSocket plan cap; a rule beyond it gets `400`), under 1,000
candles per series (trimmed back to 500), and 1,000 `EVAL:` symbols with rules in memory. An `EVAL:` symbol with no rules is evicted
to disk after 10 idle minutes, or earlier when room is needed, and restored exactly on its next use.

## How duplicate alerts are prevented

- **Edges, not states.** A rule fires only when its condition goes from false to true, and can fire again only
  after it has been seen false.
- **One transaction.** The alert row and the rule's new state (`was_true` plus a per-binding firing counter)
  are written in the same SQLite transaction. The table has a unique key on (rule, symbol, firing number) as a
  backstop. After a crash the engine either has both or neither.
- **Restarts.** On restart the live price snapshot is unknown until a fresh tick arrives, so a crossing can't
  be invented between a pre-crash tick and a post-crash one. Indicators restored from saved candles count as
  warm only when the saved history reaches up to the current candle; otherwise they stay unknown until the
  warm-up from `/time_series` merges. Neither case can fire a rule that was already true.
- **Late corrections.** When Twelve Data corrects a closed minute, the engine rewrites that candle, recomputes
  the indicators and re-judges the affected rules against the bar before it, so a correction can't fake a
  crossing.
- **`/eval/ticks`.** The request returns `200` only after all its alerts are committed, and a request is
  all or nothing.
- **News.** Each (rule, symbol, item) is recorded in the same transaction as its alert, so an item already
  alerted is skipped after a restart.
- **Daily rules.** The daily pass stores `was_true` the same way and remembers the last bar it evaluated for
  each binding, so a retried or repeated pass doesn't fire again. New rules are evaluated by the same
  goroutine, between the chunks of a running pass, so the two can't both fire a rule.

## How credits are spent

Every REST call goes through one client and one credit scheduler; the WebSocket stream is separate and costs
no credits.

- **Per-minute budget.** The scheduler grants at most 600 credits per clock minute, leaving 10 spare under the
  610 limit. On a `429` it grants nothing more until the next minute boundary.
- **Priority lanes.** Each lane has a ceiling per minute, so background work can't starve users:

  | Lane | Used by | Ceiling |
  | --- | --- | --- |
  | Interactive | backtests, charts | 600 |
  | Warm-up | stream warm-up, restart backfill, new daily rules | 560 |
  | Background | daily pass, fundamentals, news | 480 |

- **Batching.** Candle and indicator requests that differ only in their symbol and are made at about the same
  time share one API call of up to 120 symbols, which costs one credit. A 101-symbol backtest costs 1 credit
  instead of 101. Each symbol gets its own data or its own error. Fundamentals endpoints take one symbol per
  call.
- **No duplicate requests.** Identical concurrent requests share one call, and results are cached:
  - daily candles: fetched once per symbol per trading day, shared by every rule on it;
  - local indicators: computed from those candles, so they cost nothing extra;
  - other daily indicators: fetched once per (symbol, indicator spec) per trading day;
  - fundamentals: cached 18–24 hours (staggered per symbol so refreshes spread out), persisted so a restart
    costs nothing;
  - charts: candles cached for 30 seconds.
- **Stream warm-up.** 500 bars per (symbol, interval) when a symbol gets its first indicator rule, batched
  per interval.
- **Daily pass.** It runs per market a few minutes after the daily candle closes (crypto and forex after
  00:00 UTC, US stocks after the close). It loads and saves 120 symbols at a time, busiest symbols first,
  with at most 8 fundamentals calls in flight.
- **News.** Polled round-robin within 120 credits a minute, at most once a minute per symbol.

The budget is about 880,000 credits a day, so the constraint is bursts, not totals; the lanes handle those.

## Known limitations

- A symbol the WebSocket refuses gets no ticks. The engine logs it and retries after 30 seconds, then at
  doubling intervals up to 10 minutes, but the rules API doesn't report it.
- Fundamentals refresh in the same burst as the daily pass, which makes that pass slower for thousands of
  stocks (about 17 minutes for 2,000 stocks with two fundamentals endpoints each).
- Days when the engine was down aren't caught up by daily rules after a restart; each rule resumes from the
  newest bar.

## Code

Domain layout, `app/<domain>/{controller,service,repository,worker}`:

| Package | Role |
| --- | --- |
| [app/condition](app/condition) | rule AST, parser and validation, three-valued evaluation, JSON schema |
| [app/rule](app/rule) | rules CRUD |
| [app/engine](app/engine) | stream engine: candles, indicators, tick routing, `/eval/ticks`, restart |
| [app/indicator](app/indicator) | incremental indicators |
| [app/daily](app/daily) | scheduled daily pass |
| [app/backtest](app/backtest) | backtest and daily data loading |
| [app/marketdata](app/marketdata) | Twelve Data REST client, credit scheduler, caches, WebSocket |
| [app/news](app/news) | news polling |
| [app/alert](app/alert) | alerts API |
| [app/chart](app/chart) | candles for the UI |
| [app/ui](app/ui) | React UI |
| [internal/store](internal/store) | SQLite: one writer goroutine with group commit |
| [internal/bootstrap](internal/bootstrap) | wiring |
| [internal/httpx](internal/httpx) | gin middleware, errors, OpenAPI |

Adding things touches one place:

- **New operand or operator:** one file in `app/condition`.
- **New local indicator:** one registry entry in `app/indicator`.
- **New fundamentals endpoint:** nothing to add; `field` reads any endpoint.

`main.go` only runs the cobra root; `serve` is the run mode. Logging is `log/slog`; tests use `testing` only.
Design notes and decisions are in [docs/design](docs/design).

Besides unit tests there is a randomized test (`app/engine/stress_test.go`). It feeds random nested rules
and random tick streams, with restarts, through `/eval/ticks` and compares every alert with a simple
from-scratch implementation of the spec. Across 60 seeds, about 220,000 alerts match exactly.
