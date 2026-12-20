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

## Weekly paper-risk circuit breaker

The paper risk gate calculates ISO-week net P&L from closed trade net results and executable-side marks of open positions, including estimated exit charges. The weekly starting-equity baseline and state are stored in SQLite app_state and survive process restarts.

- At 5.00% weekly loss, record a warning and continue normal entry evaluation; this threshold does not reduce position size.
- At 8.00% weekly loss, latch a halt on new paper entries through the end of that ISO week.
- The halt is refreshed by the risk assessment and independently checked by the paper broker before committing a new position.
- At the first risk evaluation of a new ISO week, a new baseline is established and the prior weekly halt expires.
- Existing positions are not force-liquidated; the guardian continues protective-stop and time-based management.
- Warning and halt transitions are written to the journal. Missing or corrupt weekly risk state fails closed for new entries.

## Portfolio risk-control ownership and known gap

Risk controls are layered, not interchangeable: the paper-entry assessment checks per-trade/active exposure, daily loss and daily losing-trade limits, consecutive losing trades and the persisted weekly loss state; the paper broker repeats critical hard limits inside its serialized final entry transaction. Weekly warning/halt state is persisted in SQLite and journaled. The 5% weekly warning does not reduce size; the 8% weekly halt blocks new entries until the next ISO week. Existing positions remain under guardian management.

The consecutive-loss count currently scans closed strategy paper positions across sessions and halts at three consecutive losses. It is not a session-only counter. The weekly reset does not clear this separate consecutive-loss condition.

**Known gap:** No verified peak-equity/high-water-mark drawdown circuit breaker is present in the current entry gate. Daily and weekly loss limits do not provide equivalent peak-to-trough protection. This must remain marked NOT IMPLEMENTED until a persistent high-water-mark calculation and final broker enforcement are implemented and verified.

A complete review must trace each configured limit through both risk assessment and final broker transaction, confirm the data window and reset semantics, and confirm that a halt blocks only new entries while the guardian continues to manage open positions. A helper or documentation entry without a call from the executable entry path is not enforcement.

## Guardian stop, target and exit contract

The guardian monitors strategy-managed positions approximately every five seconds using fresh executable-side prices (bid for long exits, ask for short exits), with FYERS socket data preferred and read-only REST fallback where needed.

- It calculates cost-adjusted peak R and applies the profit-lock ladder: below 1.55R no lock; 1.55–2R lock 0R; 2–2.5R lock 1.80R; 2.5–3R lock 2.15R; at/above 3R lock peak R minus 0.45R, with a 2.15R minimum.
- A hard 2% adverse-price stop is applied. Stop updates are conservative tick-rounded, require at least max(0.25R, ₹0.15) improvement and observe a three-second cooldown. Stops are never loosened.
- The strategy computes and stores a target price based on available runway, but the current guardian does not explicitly trigger a close when that target is reached. The target is therefore not an active automatic TP rule at present.
- At/after 15:12 IST it attempts EOD square-off; prior-session positions are handled as recovery exits when clock health is valid.
- Invalid/stale quote or depth prevents an exit from being priced; one position's failure is isolated from others.

The trailing-stop levels are intended protection logic, not guaranteed realized returns. The guardian depends on this process, provider connectivity and fresh executable quotes/depth; it cannot guarantee exits during outages.

## Safety and limitations

- Host is loopback-only; FYERS is read-only; live order placement is hard-disabled.
- Paper positions/fills are local simulations, not broker executions.
- Cash sizing is 1×; no MIS leverage is simulated.
- A local SQLite lock is single-host process protection, not distributed fencing or active-active failover.
- The opt-in candle-recovery coordinator is disabled by default. A reconnect does not imply automatic gap repair.
- Historical data availability, sample evidence and software tests do not establish profitability, licensing, production readiness or broker reconciliation.


## Layer responsibility and current validation status

The executable responsibilities are separated as follows. This is the source-of-truth ownership map; dashboard stage labels are presentation and must not be treated as proof that a stage executed.

1. **Application/lifecycle** — `app.py`, `core/config.py`, process-lock and database modules: enforce local-only/paper-only configuration, initialize durable state, own worker startup/shutdown and serve routers.
2. **FYERS transport and live candles** — `services/fyers_data_socket.py`: receive read-only quote/depth messages, queue/process updates, maintain quote state and run the sole sequential completed 1m -> 5m -> 15m candle builder. This layer owns current-session candle provenance.
3. **Historical preload/instrument context** — `services/scanner_history_preload.py`, `services/fyers_history.py`, `services/exchange_calendar.py`: fetch and validate provider history, persist local history, load instrument metadata and calendar context. This is separate from socket candle construction.
4. **Rolling indicators** — `services/rolling_indicators.py`: consume detached completed-candle snapshots and calculate EMA20, ATR14, VWAP, RVOL20 and ADX14. It does not call FYERS or authorize entries.
5. **Shared scanner data preparation** — `services/scanner_data_preparation.py`: prepare/validate per-symbol completed intraday data for scanner use. It does not construct candles, reconnect the socket or perform REST fallback.
6. **Scanner orchestration and research decision** — `routers/strategy.py`, `services/scanner.py`, `services/scan_validation.py`, `services/strategy_engine.py`: gather cached history/context, evaluate symbols, apply candidate filters, rank candidates, independently validate/replay strategy decisions and produce research outcomes. A signal is not entry authorization.
7. **Paper-entry policy/authority** — `services/execution_policy.py`, `services/entry_authority.py`: calculate executable terms and portfolio exposure, then evaluate central operational, quote, candle, clock/session, journal, kill-switch and risk gates.
8. **Final paper ledger/risk enforcement** — `services/paper_broker.py`, `services/risk.py`, `services/paper_risk_config.py`: recheck critical constraints in the serialized database transaction and persist only local simulated positions. This is not a broker order adapter.
9. **Position management** — `services/paper_guardian_worker.py`, `services/paper_guardian.py`, execution-management services: monitor open strategy-managed positions and attempt exits using validated executable-side market data.
10. **Persistence/governance/diagnostics/UI** — database, journal, kill-switch, API routers and static UI: preserve audit state, expose service health and render per-symbol decisions. These layers report decisions; they must not silently manufacture readiness.

### Automatic paper mode: explicit policy distinction

The automatic paper path in `routers/strategy.py` calls the central authority with `automatic_paper_mode=True`. In `services/entry_authority.py`, this mode explicitly bypasses calibration evidence and paper-release approval and marks the experiment as uncalibrated. It does **not** bypass the other gates: the gate map still requires a valid FYERS source, execution-depth evidence, data quality, candle evidence, clear kill switch, valid exchange session and clock, valid journal, and the Phase-1 operating phase.

The current caller requests its fresh quote with `include_depth=False`, while the central authority's `execution_depth` gate requires `depth_valid=True`, `depth_source=FYERS_DEPTH`, and positive integer bid/ask depth and top quantities. This is a source-level contract that must be reconciled and regression-tested against the actual quote object returned at runtime. Do not document automatic mode as L1-only, and do not remove the L2 gate merely to make entries pass. If depth is supplied from a valid cached socket snapshot despite the request flag, prove that with tests and runtime evidence.

### Current validation boundary

The layer review is a source-level inspection, not an end-to-end runtime certification. The latest reported Actions run for commit `88b0e38e` failed; until its individual failing tests are retrieved and classified and the full required suite passes, the socket/candle, indicator, scanner, entry and guardian layers remain **NOT REGRESSION-VERIFIED**. A documentation update does not change that status.

Known policy/implementation limitations remain explicit: no verified persistent peak-equity/high-water-mark drawdown halt is present; the guardian has no explicit target-hit take-profit close; and the automatic-paper depth contract above needs runtime/test reconciliation. These are not to be represented as implemented controls.
