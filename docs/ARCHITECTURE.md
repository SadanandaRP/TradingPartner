# Architecture

TradingPartner is a local-first FastAPI modular monolith:

`browser UI -> FastAPI routers -> domain services -> SQLite WAL journal/state`.

## Process lifecycle

- FastAPI lifespan acquires an OS advisory single-instance lock beside the configured database.
- Database initialization and ephemeral history-cache reset happen before background workers start.
- The history reset clears the FYERS historical cache tables, in-process history caches/diagnostics and local JSON history-cache files. It deliberately preserves paper positions, journal events, risk state, app state and operator configuration.
- Workers are stopped during application shutdown. Scanner/guardian/history producers are stopped before the shared FYERS REST executor receives a bounded shutdown/drain request; outstanding SDK calls are reported rather than waited on indefinitely. If a worker or shutdown callback remains active, the process lock is retained until process exit so another process cannot reset or write the same runtime state concurrently.
- Every FYERS socket object receives a monotonically increasing in-process instance identity. Its connect/message/error/close callbacks capture that identity; callbacks from detached older socket objects are ignored. Socket start, stop and reconnect recovery advance the feed generation. Quote Snapshot Store quote/depth observations are invalidated on generation change, and stale-generation quote publications are rejected. Candle Store rows remain durable/read-only, but scanner and final entry checks compare each symbol's active Candle Store generation with the current socket generation before use.
- Historical REST calls use a separate two-worker executor with bounded in-flight admission and per-call timeout. Shutdown requests cancellation of queued work and waits only for the configured bounded drain interval; a timed-out caller does not release capacity until its underlying SDK call actually exits.

## Market-data flow

1. One FYERS read-only Data Socket receives quote/depth updates.
2. Socket callbacks enqueue messages; the event pipeline updates quote state and observed 1-minute candle state.
3. The bucket-based candle builder performs ordered, non-overlapping passes: complete/validate socket-owned 1m rows, build closed 5m buckets from exactly five completed 1m constituents, then build closed 15m buckets from exactly three committed completed 5m Candle Store rows.
4. After construction, completed 1m/5m/15m rows are published to the canonical Candle Store through a bounded non-blocking queue. The producer never waits for store processing or acquires the store lock.
5. Only observed tick data is used for current-session candles. Forming buckets are not published as completed. No synthetic candles are generated.
6. Provider history is ingested separately by the startup history-preload worker with explicit `FYERS_HISTORY_BOOTSTRAP` provenance. A live builder row takes precedence at the same timestamp. Candle gaps remain visible and do not, by themselves, globally stop scanning.

## Startup history preload

The startup preload worker owns FYERS historical-candle requests. After successful FYERS authentication, it starts independently at the same next future 5-minute wall-clock boundary as the WebSocket and candle-construction pipeline. The scanner worker may already be running, but its Data Feed Quality gate remains closed until required live Candle Store coverage is present. It loads:
- 35 calendar days of daily history;
- a fresh 23-calendar-day request window of 5-minute history for configured equities and index context;
- validated daily history is persisted locally; validated 5m history and real 15m aggregates are published into Candle Store for read-only scanner and indicator access.

The 5-minute history is checked against the trailing 20 expected NSE sessions. Daily history is checked for sufficient prior-session coverage. Preload runs asynchronously and reports readiness/errors per symbol. NIFTY 50 and India VIX index context are loaded first; equity preloads then run with bounded concurrency. An individual equity history failure is a symbol-level diagnostic, not a blanket failure for all other symbols.

The global Data Feed Quality gate requires the bucket builder's `initial_15m_builder_pass_complete` flag for the active feed generation **and at least one successful, source-valid, fresh, complete 15m socket output in that same generation**. A builder pass alone is not enough: zero usable initial 15m outputs leaves the global feed degraded. The separate `initial_15m_construction_complete` diagnostic is true only when the required universe has usable 15m outputs without 15m build failures; it is not used as an all-symbol global blocker. Missing or failed peers remain in `initial_15m_symbols_missing` and are handled by their own per-symbol scanner readiness checks. One symbol's missing output or build failure must not hold otherwise-ready peers behind the startup barrier.

Intraday scanner, integrity, rolling-indicator and candle-diagnostic reads come only from Candle Store. Scanner preparation and its volume-provenance adapter have no socket-module dependency; transport state remains the socket/dashboard's responsibility, while scanner freshness and generation consistency are judged from completed Candle Store evidence. Daily context reads the local preload cache. Scanner cycles do not issue historical REST requests. Quote/depth REST operations are separate and remain subject to the shared provider limiter. Automatic scanner candidate checks and active-5m volume verification must not dispatch historical REST requests; unavailable live active-5m volume fails closed rather than falling back to history. The separate operator-initiated manual paper-position endpoint may request correlation history through the shared, quota-governed history service. Its daily pairwise correlation requires 60 consecutive verified NSE sessions (61 closes) and its intraday correlation requires consecutive completed 15m bars; missing expected daily sessions do not get bridged into multi-session returns.

## Rolling-indicator worker

The indicator worker polls full read-only Candle Store revisions and calculates from completed 5m/15m rows. It has no FYERS/socket dependency and never blocks tick ingestion. The old builder-to-indicator snapshot buffer is removed; Candle Store is the sole candle read model.

- 5m: EMA20 (SMA seed then EMA recurrence), ATR14 (Wilder smoothing), session-reset VWAP, and RVOL20 (current volume divided by the preceding 20-bar average).
- 15m: conventional Wilder ADX14 (Wilder-smoothed directional movement and true range, followed by Wilder-smoothed DX).
- Seed history is read from completed `FYERS_HISTORY_BOOTSTRAP` rows in Candle Store, including completed current-session provider-history rows when available. Live socket-built rows are merged afterward and take precedence at matching timestamps. The worker makes no REST or SQLite candle reads.
- The store writer serializes deduplication, correction handling and bounded retention. Each symbol's rows retain their active feed-generation provenance; the socket lifecycle invalidates the separate Quote Snapshot Store on generation changes, while scanner and entry consumers reject Candle Store data whose active generation does not match the current socket generation. Rolling indicators poll per-symbol store revisions and rebuild when retained rows change.
- Candle Store queue overflow/writer failure is latched as DEGRADED and blocks Data Feed Quality; consumers remain read-only.
- Indicator status is diagnostic. It does not itself authorize an entry or enable live orders.

## Background workers

- FYERS Data Socket and candle pipeline: market-data ingestion and bucket-based local candle construction; the only live-candle publisher.
- Candle Store writer: canonical completed-candle index, provenance, deduplication, corrections and read-only consumer API.
- Startup history preload: sole owner of historical candle preload requests and the only history publisher into Candle Store.
- Rolling indicators: asynchronous polling/calculation from completed Candle Store rows.
- Research scanner: 300-second cadence, single-flight scan and paper-entry governance.
- Paper guardian: strategy-managed position monitoring, approximately every five seconds.
- Pre-market intelligence and deferred research scheduler: separate research/maintenance workers.

## Scanner and paper-entry authority

The scanner produces research signals and per-symbol decisions. It does not directly imply an order. Final symbol-candle evidence is rechecked from the canonical read-only Candle Store: the latest completed current-session 5m trigger and its five completed live-builder 1m constituents; the latest eligible completed 15m bar and its three committed 5m constituents; matching active feed-generation provenance; and a READY, synchronized rolling-indicator snapshot whose 5m/15m timestamps and EMA20, ATR14, VWAP, RVOL20 and ADX14 values match the signal. The final authority must not read socket-private candle caches. The paper broker repeats these candle/generation checks and serializes final entry checks in a SQLite write transaction, including paper-only mode, kill switch, latest quote/depth, exchange session, security-master state, slot/duplicate, participation, margin and risk checks. Only then can a local simulated position be persisted.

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

**Peak-equity drawdown control:** The paper account persists a high-water mark in SQLite and blocks new entries when current marked equity is 10% or more below that peak (configurable with `PAPER_MAX_PEAK_DRAWDOWN_PCT`, constrained to 1–50%). Open-position executable-side marks and estimated costs are included. The guardian refreshes the MTM high-water sample on its five-second management cadence; entry readiness requires a fresh successful sample. The final broker transaction independently recomputes the drawdown against the persisted peak. The threshold is recoverable rather than permanently latched: entries remain blocked while drawdown is at/above the threshold and can resume only after marked equity recovers below it. This source implementation still requires authorized tests and runtime evidence before it can be treated as operationally verified.

A complete review must trace each configured limit through both risk assessment and final broker transaction, confirm the data window and reset semantics, and confirm that a halt blocks only new entries while the guardian continues to manage open positions. The peak-drawdown control is recoverable on marked-equity recovery; daily and weekly circuit breakers retain their own independent reset semantics. A helper or documentation entry without a call from the executable entry path is not enforcement.

## Guardian stop, target and exit contract

The guardian monitors strategy-managed positions approximately every five seconds using fresh executable-side prices (bid for long exits, ask for short exits) from the detached Quote Snapshot Store. Routine monitoring does not dispatch FYERS REST requests; it reads detached L1/L2 socket observations only.

- It calculates cost-adjusted peak R and applies the profit-lock ladder: below 1.55R no lock; 1.55–2R lock 0R; 2–2.5R lock 1.80R; 2.5–3R lock 2.15R; at/above 3R lock peak R minus 0.45R, with a 2.15R minimum.
- The active guardian does not apply a separate fixed-percentage hard stop: it evaluates the persisted structural/current stop and the cost-aware trailing policy. The shared protective-management helper supports an optional hard stop only when a caller explicitly supplies `hard_stop_pct`; the active guardian does not supply it. Stop updates are conservative tick-rounded, require at least max(0.25R, ₹0.15) improvement and observe a three-second cooldown. Stops are never loosened.
- The strategy may calculate and store a reference target from available runway. This target is an entry-eligibility/order-term reference only; reaching it does not trigger a close. The 2R requirement is minimum available runway at entry, not a fixed take-profit. The guardian manages exits through protective/trailing-stop rules, prior-session recovery and end-of-day square-off. Exit pricing uses verified executable-side quote/depth evidence and the documented capacity/fallback rules.
- At/after 15:12 IST it attempts EOD square-off; prior-session positions are handled as recovery exits when clock health is valid.
- Invalid/stale quote or depth prevents an exit from being priced; one position's failure is isolated from others.
- Exit-capacity rule: when a fresh L2 book exists but its cumulative executable-side quantity is below the position size, the guardian records an exit-capacity failure and leaves the position open for retry. L1 fallback is reserved for missing/stale L2 evidence, not a known insufficient book. Routine guardian monitoring reads only the detached quote/depth stores and does not dispatch REST requests.

The trailing-stop levels are intended protection logic, not guaranteed realized returns. The guardian depends on this process, provider connectivity and fresh executable quotes/depth; it cannot guarantee exits during outages.

## Safety and limitations

**Daily security controls:** `services/scanner.py` retains the FYERS NSE-CM symbol-master `tradeStatus`, `exSeries`, `asmGsmVal`, `upperPrice`, `lowerPrice`, `previousClose` and `isCasEligible` fields. The paper-entry path blocks inactive/non-EQ instruments, non-clear or missing surveillance status, malformed band data, prices outside published bands and prices within 0.50% of either published circuit. The same local master is rechecked inside the serialized broker commit; no REST request is made in the scanner or final transaction. If the daily master is missing/stale or a configured symbol lacks a control row, the entry fails closed. The master is refreshed daily and cannot guarantee detection of intraday exchange or broker changes.

- Host is loopback-only; FYERS is read-only; live order placement is hard-disabled.
- Paper positions/fills are local simulations, not broker executions.
- Paper MIS sizing is simulated at a maximum 4× gross-notional multiplier with a 25% minimum margin reserve; the 98% utilization cap applies to reserved margin. This is a local paper assumption, not a live FYERS margin quote or an eligibility decision. Each paper position persists its leverage factor; positions created before this migration default to 1× margin reservation so existing exposure is not understated. Before paper entry, the current daily FYERS NSE-CM symbol master is checked for active trade status, EQ series, ASM/GSM surveillance indicators and published upper/lower circuit prices; entries within 0.50% of a published band are blocked. These are daily-master checks, not intraday exchange surveillance or a broker margin check. Live FYERS MIS eligibility and actual margin remain unverified; live order placement is disabled.
- A local SQLite lock is single-host process protection, not distributed fencing or active-active failover.
- The opt-in candle-recovery coordinator is disabled by default. A reconnect does not imply automatic gap repair.
- Historical data availability, sample evidence and software tests do not establish profitability, licensing, production readiness or broker reconciliation.


## Layer responsibility and current validation status

The executable responsibilities are separated as follows. This is the source-of-truth ownership map; dashboard stage labels are presentation and must not be treated as proof that a stage executed.

1. **Application/lifecycle** — `app.py`, `core/config.py`, process-lock and database modules: enforce local-only/paper-only configuration, initialize durable state, own worker startup/shutdown and serve routers.
2. **FYERS transport and live candles** — `services/fyers_data_socket.py`: receive read-only quote/depth messages, queue/process updates, maintain quote state and run the sole bucket-based completed-candle builder. It finalizes socket-owned 1m rows, groups exact closed 1m constituents into 5m buckets, then groups exact committed 5m Candle Store constituents into 15m buckets. Its only downstream candle write is the non-blocking completed-row publication boundary.
3. **Candle Store** — `services/candle_store.py`: serialize live/history publication, own the completed-candle rolling indexes, provenance, deduplication, corrections and bounded retention. It exposes detached read-only reads/diagnostics to every consumer.
4. **Historical preload/instrument context** — `services/scanner_history_preload.py`, `services/fyers_history.py`, `services/exchange_calendar.py`: fetch and validate provider history; only the preload worker publishes validated intraday rows into Candle Store. Daily history remains in the local preload database. This is separate from socket candle construction.
5. **Rolling indicators** — `services/rolling_indicators.py`: poll Candle Store revisions and calculate EMA20, ATR14, VWAP, RVOL20 and ADX14. It does not call FYERS, mutate Candle Store or authorize entries.
6. **Shared scanner data preparation** — `services/scanner_data_preparation.py` and `services/candle_store_scanner_bundle.py`: own per-symbol completed 5m OHLCV integrity and freshness, current-session validation derived from that same validation, canonical 5m-to-15m synchronization and 15m freshness, session-volume provenance, and the 20-session same-time RVOL calculation. The scanner adapter reads one consistent detached 5m/15m Candle Store bundle and derives session-volume evidence only from the published completed 5m row diagnostics (bucket validity, stored session-counter validity and an in-bucket trade timestamp); it does not acquire the socket lock or require a separate socket quote-age snapshot. Executable paper entry still independently requires a fresh live quote. It has no FYERS socket import and does not read socket locks, transport state, quote caches, tick state or private candle caches. Prepared results are keyed by feed generation, candle fingerprint and expected exchange-session window; the deterministic volume-baseline result is separately cached by the exact feed snapshot. It does not construct candles, reconnect the socket or perform REST fallback.
7. **Scanner orchestration and research decision** — `routers/strategy.py`, `services/scanner.py`, `services/scan_validation.py`, `services/strategy_engine.py`: gather cached daily history/context, consume shared intraday preparation, apply candidate-level volume/RVOL qualification using the prepared result, perform one final ranking pass, evaluate each ranked candidate once, independently validate signal arithmetic and produce research outcomes. It does not repeat feed synchronization, current-session candle validation, the 20-session RVOL calculation or a separate 20-session candle/timestamp audit. A signal is not entry authorization.
8. **Paper-entry policy/authority** — `services/execution_policy.py`, `services/entry_authority.py`: calculate executable terms and portfolio exposure, then evaluate central operational, quote, candle, clock/session, journal, kill-switch and risk gates. At final strategy authorization, `_validated_local_candle_evidence` also reconciles the same symbol's current-generation preparation snapshot and requires all eight per-symbol readiness stages to remain PASS; it rechecks the latest completed 5m/15m bars, their provenance/constituents, rolling-indicator synchronization and candle freshness.
9. **Final paper ledger/risk enforcement** — `services/paper_broker.py`, `services/risk.py`, `services/paper_risk_config.py`: repeat the critical quote/depth, candle-generation/freshness, security-master, session, slot, participation, margin, kill-switch and risk checks in the serialized database transaction and persist only local simulated positions. This is not a broker order adapter.
10. **Position management** — `services/paper_guardian_worker.py`, `services/paper_guardian.py`, execution-management services: monitor open strategy-managed positions and attempt exits using validated executable-side market data.
11. **Persistence/governance/diagnostics/UI** — database, journal, kill-switch, API routers and static UI: preserve audit state, expose service health and render per-symbol decisions. These layers report decisions; they must not silently manufacture readiness.

### Automatic paper mode: explicit policy distinction

The automatic paper path in `routers/strategy.py` calls the central authority with `automatic_paper_mode=True`. In `services/entry_authority.py`, this mode explicitly bypasses calibration evidence and paper-release approval and marks the experiment as uncalibrated. It still requires its operational, data-quality, candle, clock/session, journal, kill-switch and risk gates. The central authority consumes a fresh, valid two-sided L1 quote and does not itself request L2.

The final serialized broker transaction independently rechecks the latest socket quote and fresh socket L2 top-of-book displayed size sufficient for the requested quantity for **both** automatic and manual paper entries. The automatic caller's `include_depth=False` and `allow_rest_fallback=False` settings therefore keep the scanner/authority path L1-only and REST-free; they do not waive the broker's final read-only depth-store check. The separate operator-initiated manual paper-entry endpoint may obtain a fresh FYERS REST quote and L2 book for its preflight and portfolio-liquidity checks, but the final broker transaction still requires the latest socket quote and socket L2 snapshot to match the executable prices and quantity before committing.

### Current validation boundary

The layer review is a source-level inspection, not an end-to-end runtime certification. The active live candle-construction design is bucket-based: the protected socket-owned 1m rows are grouped into exact closed 5m buckets, then committed 5m Candle Store rows are grouped into exact closed 15m buckets. Socket callback/message queues remain for transport ingestion; they are not the removed event-driven 5m/15m aggregation architecture. The separate event-driven candle aggregation worker is not part of the active architecture. Rolling indicators poll Candle Store rather than receiving builder snapshots. Socket callbacks, tick parsing/processing and 1m construction remain protected.

Known release limitations remain explicit: the peak-equity drawdown control is present in source but still requires authorized regression tests and operational evidence. There is no target-hit exit control: a stored reference target does not close a position; the 2R requirement is entry runway only. Automatic-paper depth/quote behavior also needs runtime reconciliation. Source presence is not release verification.


## 2R runway and executable-price contract

A strategy signal carries the raw structural-stop and runway inputs: pullback
extremes, ATR(14), the 14-session average daily high-low range, regular-session
open, current-session high/low, observed spread and forward obstacle levels.
ADR capacity is 85% of the 14-session average daily high-low range, less the
actual current-session high-low range already consumed. Directional movement
from the open remains a diagnostic; it is not substituted for range consumption.

Forward obstacle distance is reduced by a buffer equal to the greater of one
instrument tick or the observed full bid/ask spread expressed as a price
distance. Forward levels include previous-session extremes, confirmed
two-left/two-right pivots from recent completed daily history, the most recent
fully completed ISO week high/low, and current-session high/low. The current
ISO week is excluded from weekly levels; incomplete/future daily bars are not
used.

The independent decision validator rebuilds the structural stop and available
runway from these inputs. The executable order contract repeats the 2R and
target-boundary checks using the actual quote-side entry (ask for LONG, bid for
SHORT), extends the session range if that quote moves beyond signal-time
high/low, and recalculates the spread buffer from actual bid/ask. Insufficient
executable room rejects paper entry. The 2R value remains a minimum
entry-space requirement, not a fixed take-profit.

The 2R value is a minimum entry-space requirement, not a fixed take-profit.
The existing cost-adjusted protective-stop ladder and uncapped upside remain
unchanged. The trailing calculation uses the uncapped observed peak R.

## Central paper risk configuration

`PAPER_MAX_OPEN_POSITIONS` is read from the local environment by `services/paper_risk_config.py` (default `2`). The parser accepts any positive whole number and rejects malformed, zero, or negative values. The resulting `MAX_OPEN_POSITIONS` value is consumed by `services/risk.py`, `services/execution_policy.py` and `services/paper_broker.py`; the broker rechecks the configured limit inside its serialized position-open transaction. A per-call override cannot widen the configured live paper limit and mismatched overrides are rejected. The default remains two positions unless the operator deliberately changes the local setting. Historical replay reads the same configured slot count but uses a separate position-scaled replay risk policy; it does not inherit the live paper risk percentages.

The execution-policy layer preserves the stable rejection identifier `MAX_OPEN_POSITIONS_EXCEEDS_CONFIGURED_LIMIT` when a caller supplies a per-call slot limit that differs from the configured value. The CI paper-readiness workflow includes dedicated environment-parser (`tests/test_paper_risk_config.py`), preliminary-risk (`tests/test_risk_position_limit.py`), execution-policy and paper-broker regression tests. These tests are part of the focused stage; later full-suite, coverage and readiness stages run only if that stage succeeds. The latest workflow result, not the presence of these tests in source, determines whether CI is passing.

Structural stop distance is validated at both preliminary risk evaluation and final broker validation: minimum `max(ATR14, 0.45% of entry)`, maximum `1.50% of entry`. The 1.50% ceiling is symbol-specific stop-distance validation, separate from quantity sizing, cost-inclusive stop-risk, portfolio active-risk and reward/risk checks.


## Historical replay is a separate research execution path

Historical replay is implemented by `services/historical_validation_worker.py`, `services/historical_validation.py`, `services/historical_market_context.py`, `services/historical_strategy_engine.py`, `services/historical_scan_validation.py`, `services/historical_indicator_state.py`, `services/historical_indicator_parity.py`, `services/historical_candle_continuity.py`, `services/historical_replay_policy.py` and `services/backtest.py`. It does not use the live scanner's entry authorization, the live paper broker, the FYERS socket or the live guardian as its execution engine. It reads provider historical candles, reconstructs point-in-time signals, then runs a separate centralized portfolio simulation.

The current historical policy is v43. Its exact directional score floors are STRONG_BULLISH 78, WEAK_BULLISH 82, STRONG_BEARISH 80 and WEAK_BEARISH 95. Candidate generation remains at 70 so baseline and score-only sensitivity diagnostics share the candidate superset; baseline trade selection applies the recorded regime-specific minimum score. The WEAK_BULLISH-only daily NIFTY proxy admits BULLISH or SIDEWAYS daily states and rejects BEARISH, insufficient, missing or unrecognized states. The daily proxy is based on 20 completed prior-session close-to-close changes with ±1.5% classification boundaries; no same-session daily close is used.

Historical structural stops use a 0.85×ATR14 buffer, minimum max(ATR14, 0.60% of entry), maximum 1.50%, and adverse tick rounding. Historical SHORT triggers alone have the additional full-range <=1.35×ATR14 check. The historical minimum risk-utilization floor is 20% of the per-trade risk budget, measured after final risk/margin/participation quantity caps using cost-inclusive stop risk. It rejects only values below 20%; it does not increase quantity. Historical per-trade risk remains 2%; portfolio aggregate active stop risk, weekly thresholds and peak drawdown scale from the two-slot baseline according to effective replay slots. Maximum replay worker count is three; portfolio accounting stays in the parent process.

For the complete parameter inventory, data assumptions, stage ordering, accounting model, limitations and validation evidence, see [Historical replay correctness](HISTORICAL_REPLAY_CORRECTNESS.md) and [Codebase implementation reference](CODEBASE_REFERENCE.md).
