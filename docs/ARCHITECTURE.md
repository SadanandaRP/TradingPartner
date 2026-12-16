# Architecture

TradingPartner is a local-first FastAPI modular monolith:

`browser UI -> FastAPI routers -> domain services -> SQLite WAL journal/state`.

## Process lifecycle

- FastAPI lifespan acquires an OS advisory single-instance lock beside the configured database.
- Database initialization and ephemeral history-cache reset happen before background workers start.
- The history reset clears the FYERS historical cache tables, in-process history caches/diagnostics and local JSON history-cache files. It deliberately preserves paper positions, journal events, risk state, app state and operator configuration.
- Workers are stopped during application shutdown. If a worker or shutdown callback remains active, the process lock is retained until process exit so another process cannot reset or write the same runtime state concurrently.

## Market-data flow

1. One FYERS read-only Data Socket receives quote/depth updates.
2. Socket callbacks enqueue messages; the event pipeline updates quote state and observed 1-minute candle state.
3. A dedicated candle-builder worker performs ordered timeframe passes: complete/validate 1m, build 5m from 1m, then build 15m from 5m.
4. Only observed tick data is used for current-session candles. Forming buckets are not treated as completed. No synthetic candles are generated.
5. Provider history is stored separately with provenance and is not relabelled as socket-built current-session data. Candle gaps remain visible and do not, by themselves, globally stop scanning.

## Startup history preload

The startup preload worker owns FYERS historical-candle requests. It is launched after the socket and before the scanner worker. It loads:
- 35 calendar days of daily history;
- a fresh 23-calendar-day request window of 5-minute history for configured equities and index context;
- validated history is persisted locally for later read-only access by the scanner and indicator worker.

The 5-minute history is checked against the trailing 20 expected NSE sessions. Daily history is checked for sufficient prior-session coverage. Preload runs asynchronously and reports readiness/errors per symbol. NIFTY 50 and India VIX index context are loaded first; equity preloads then run with bounded concurrency. An individual equity history failure is a symbol-level diagnostic, not a blanket failure for all other symbols.

Scanner historical-candle evaluation reads the local preload cache and does not issue historical REST requests. Quote/depth REST operations are separate and remain subject to the shared provider limiter.

## Rolling-indicator worker

A bounded queue receives detached completed 5m/15m candle snapshots only after the sequential candle build and validation path. The indicator worker has no FYERS/socket dependency and never blocks tick ingestion.

- 5m: EMA20 (SMA seed then EMA recurrence), ATR14 (Wilder smoothing), session-reset VWAP, and RVOL20 (current volume divided by the preceding 20-bar average).
- 15m: conventional Wilder ADX14 (Wilder-smoothed directional movement and true range, followed by Wilder-smoothed DX).
- Seed history is read from local SQLite preload data; this worker makes no REST requests.
- Queue overflow is counted; a newer full retained snapshot can replace an older queued snapshot.
- Duplicate/out-of-order/corrected candle handling is generation-aware; changed retained rows cause state rebuild. Worker errors clear the published numerical indicator values and mark the symbol ERROR.
- Indicator status is diagnostic. It does not itself authorize an entry or enable live orders.

## Background workers

- FYERS Data Socket and candle pipeline: market-data ingestion and sequential local candle construction.
- Startup history preload: sole owner of historical candle preload requests.
- Rolling indicators: asynchronous calculation from completed candles.
- Research scanner: 300-second cadence, single-flight scan and paper-entry governance.
- Paper guardian: strategy-managed position monitoring, approximately every five seconds.
- Pre-market intelligence and deferred research scheduler: separate research/maintenance workers.

## Scanner and paper-entry authority

The scanner produces research signals and per-symbol decisions. It does not directly imply an order. The paper broker separately serializes final entry checks in a SQLite write transaction, including paper-only mode, kill switch, quote/source/freshness, exchange session, slot/duplicate and risk checks. Only then can a local simulated position be persisted.

Paper guardian failures are isolated so one position's unavailable quote or failed close does not intentionally discard management of unrelated positions. Exit validation is repeated within the serialized database close transaction.

## Safety and limitations

- Host is loopback-only; FYERS is read-only; live order placement is hard-disabled.
- Paper positions/fills are local simulations, not broker executions.
- Cash sizing is 1×; no MIS leverage is simulated.
- A local SQLite lock is single-host process protection, not distributed fencing or active-active failover.
- The guardian depends on this process, FYERS connectivity and fresh executable quotes/depth; it cannot guarantee exits during power, network, machine or provider outages.
- The opt-in candle-recovery coordinator is disabled by default. A reconnect does not imply automatic gap repair.
- Historical data availability, sample evidence and software tests do not establish profitability, licensing, production readiness or broker reconciliation.
