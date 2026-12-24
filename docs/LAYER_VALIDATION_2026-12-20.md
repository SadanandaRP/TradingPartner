# Layer validation and ownership map — 2026-12-20

## Scope and evidence

Repository: `SadanandaRP/TradingPartner`  
Branch inspected: `main`  
Source revision reviewed: `90be66fec8ceea1e6fe16c003f0cdda46e013fe5`. Corrective implementation commits are listed in the repository history; this document does not claim those changes passed CI.

This document records a source-level review of the major execution layers and their ownership boundaries. It is not a local Windows runtime test, a live FYERS certification, a complete static call-graph proof, or a passing regression report.

## Superseding source updates after this review

This dated review is historical. Later source commits added the guardian's executable-side `AUTO_TARGET` close, a persistent MTM-aware paper-equity high-water mark with a configurable 10% default drawdown breaker and final broker recheck, and next-future-5-minute-boundary startup dispatch. Those changes are **source-present, not runtime-verified**; this historical snapshot must not be read as the current implementation status. The latest reported GitHub Actions run for this revision failed. Individual failing test names were not available in the evidence inspected for this review, so no failure is classified here as fixed or harmless.

## Layer responsibilities and findings

| Layer | Primary source | Responsibility | Review status |
|---|---|---|---|
| Application lifecycle/configuration | `app.py`, `core/config.py`, `core/process_lock.py` | Validate local-only/paper-only configuration, initialize state, acquire process lock, start/stop workers, expose routers | Source reviewed; lifecycle tests pending |
| FYERS transport and candles | `services/fyers_data_socket.py` | Read-only quote/depth ingestion, message queues, quote state, sole sequential 1m -> 5m -> 15m live candle builder | Ownership reviewed; regression tests not verified |
| Historical preload | `services/scanner_history_preload.py`, `services/fyers_history.py` | Own historical REST requests, validate/persist provider history and supply local cache | Ownership reviewed; quota/auth/restart tests pending |
| Instrument/calendar context | `services/scanner.py`, `services/exchange_calendar.py` | Instrument metadata/tick-size and NSE calendar context | Source reviewed; boundary tests pending |
| Candle Store | `services/candle_store.py` | Canonical completed 1m/5m/15m index, provenance, deduplication, correction handling and read-only access | Source-integrated; runtime/overflow recovery evidence pending |
| Rolling indicators | `services/rolling_indicators.py` | Poll read-only Candle Store revisions; calculate 5m EMA20/ATR14/VWAP/RVOL20 and 15m ADX14 | Source-integrated; numerical/rebuild tests not verified |
| Shared data preparation | `services/scanner_data_preparation.py` | Own 5m integrity/freshness, current-session validation, canonical 15m synchronization/freshness, session-volume provenance and same-time 20-session RVOL; cache by feed generation, OHLCV fingerprint and session window | Ownership and cache behavior covered by focused regression tests; full suite pending |
| Scanner orchestration | `routers/strategy.py`, `services/scanner.py` | Consume prepared intraday snapshot; apply candidate-level volume/RVOL qualification, perform one final ranking pass, evaluate each candidate once and persist research outcomes | Source path reviewed; full regression not verified |
| Independent scan validation | `services/scan_validation.py` | Validate indicator evidence and signal arithmetic independently; no second runtime strategy replay | Source path reviewed; failure-path tests pending |
| Strategy evaluation | `services/strategy_engine.py` | Pure research evaluation: setup, score, trigger, stop/target and runway | Boundary reviewed; numerical parity tests pending |
| Entry policy/authority | `services/execution_policy.py`, `services/entry_authority.py` | Executable order terms, quantity/exposure policy and central final authorization gates | Source reviewed; automatic L1 and explicit non-automatic L2 paths distinguished |
| Paper broker/risk | `services/paper_broker.py`, `services/risk.py`, `services/paper_risk_config.py` | Final serialized risk checks and local simulated-position persistence | Source reviewed; full transactional regression not verified |
| Position guardian | `services/paper_guardian_worker.py`, `services/paper_guardian.py` | Monitor strategy-managed positions and attempt protective/time-based exits | Source reviewed; target-hit TP absent; runtime tests pending |
| Persistence/governance | `core/database.py`, `core/journal.py`, `recovery/kill_switch.py` | Durable state, journal integrity and entry freeze controls | Connections reviewed; fault-injection tests pending |
| API/dashboard/diagnostics | `routers/api.py`, `routers/strategy.py`, `static/*` | Expose runtime state and per-symbol decisions | Partial source review; API-to-UI contract verification remains pending |

## Execution boundaries

- FYERS is read-only; live order placement remains hard-disabled.
- Current-session candles are socket-observed and built in strict 1m -> 5m -> 15m order. No synthetic candles are permitted.
- Historical provider candles remain provenance-separated from current-session socket candles.
- Rolling indicators consume completed Candle Store rows through read-only APIs and do not own socket ingestion or historical REST requests.
- Scanner signals are research proposals, not entry authorization.
- The paper broker is the final local-ledger enforcement point; it must never be described as an exchange-order gateway.
- Per-symbol data failures should remain per-symbol outcomes and should not become a blanket block for unrelated eligible symbols.

## Confirmed source-level limitations and unresolved contracts

### 1. Automatic-paper calibration bypass is limited

The scanner calls `authorize_paper_entry(..., automatic_paper_mode=True)`. That mode bypasses calibration evidence and paper-release approval because the mode is explicitly an uncalibrated paper experiment. It does not bypass the authority's other gates.

### 2. Automatic L1 and non-automatic L2 are separate authorization paths

The automatic scanner path calls the authority with `automatic_paper_mode=True` and obtains a fresh quote with `include_depth=False` and `allow_rest_fallback=False`. The automatic branch validates a fresh, valid two-sided L1 quote and does not require L2 depth. The L2 depth gate applies to the separate non-automatic authorization path. A stale router comment and earlier documentation incorrectly conflated these paths; both have been corrected. Keep regression coverage for the branch distinction.

### 3. Target is stored, not an automatic take-profit

The strategy computes and persists a target reference. The guardian source reviewed does not contain an explicit target-hit close action. Protective-stop and time-based exits are separate. Do not report target price as an active automatic TP.

### 4. Peak-equity drawdown halt is not implemented/verified

No persistent high-water-mark calculation and independent final broker enforcement were verified. Daily loss, consecutive-loss and weekly controls are distinct and do not replace peak-to-trough drawdown protection.

### 5. Regression status is failed / unverified

The latest reported Actions run for `88b0e38e` failed. The available evidence did not include the individual failed test names/logs. Therefore:

- Do not claim the full test suite passed.
- Do not classify failures as stale tests or harmless without examining assertions and source behavior.
- Do not weaken tests to improve the pass count.
- Do not modify the FYERS socket, candle builder or rolling-index synchronization as part of documentation cleanup.
- After obtaining logs, classify each failure as product defect, stale test contract, environment/dependency issue, or protected socket/candle regression. Then rerun the complete required suite.

## Required validation evidence by layer

| Layer | Required tests/evidence before marking validated |
|---|---|
| Lifecycle | Partial startup failure, repeated shutdown, worker timeout, process-lock retention and restart persistence |
| Socket/candles | Queue ordering/overflow, reconnect, duplicate/out-of-order ticks, interval boundaries, source coverage and strict 1m -> 5m -> 15m derivation |
| Historical preload | Authentication timing, REST quota exhaustion, stale/missing history, per-symbol failure isolation and restart cache reset |
| Rolling indicators | Independent batch parity, warmup, session VWAP reset, corrected-candle rebuild, feed-generation changes and worker error clearing |
| Shared preparation | Completed-bar-only inputs, freshness, per-symbol cache invalidation and feed-generation changes |
| Scanner | Exact stage order, per-symbol ledger completeness, independent failures, reuse of feed-prepared volume/RVOL, one final ranking pass, single strategy evaluation and independent decision arithmetic |
| Strategy | Golden fixtures for impulse/pullback/trigger, scoring, stop/target tick rounding and runway calculations |
| Entry authority | Every gate independently failed/passed, automatic calibration bypass, L2 depth evidence, journal/clock/calendar and candle freshness |
| Paper broker | Concurrent entry attempts, duplicate symbol, slots, tick alignment, stale quote, session close, daily/weekly/consecutive loss and rollback on transaction failure |
| Guardian | Long/short executable-side stop, every trailing threshold, cooldown, tick rounding, EOD/recovery, unavailable quote/depth and per-position isolation; separately prove no TP trigger exists |
| API/dashboard | Every table column traced to API producer and persisted source; empty, stale, rejected and unavailable states rendered accurately |

## Change-control boundary

This document update does not authorize changes to socket ingestion, candle construction, rolling-index synchronization, strategy thresholds, paper risk limits or live-order controls. Any such change requires an explicit scoped decision and regression evidence. A documentation claim must be updated only after the corresponding executable path and tests support it.

## Related documents

- [Architecture](ARCHITECTURE.md)
- [Scanner policy](SCANNER_POLICY.md)
- [Strategy engine](STRATEGY_ENGINE.md)
- [Paper trading validation](PAPER_TRADING_VALIDATION.md)
- [Release gates](RELEASE_GATES.md)


## Candle Store integration addendum — 2026-12-24

Source revision reviewed: `baa4c129fd75729e3720684a1795f3076f8ca364` (`main`). This is a source-level integration review only. No tests were run and no local Windows runtime/dashboard verification was performed.

### Implemented source flow

- `services/candle_store.py` is the canonical in-memory completed-candle read model for 1m, 5m and 15m. Its reader APIs return detached copies; consumers cannot mutate stored rows through the public read interface.
- The Candle Store writer starts before startup alignment, socket startup or history preload. It is stopped only after producers and downstream readers have stopped.
- The protected live builder publishes newly completed 1m rows after finalization and completed 5m/15m rows after their existing aggregation pass. Publication uses bounded `put_nowait`; it does not acquire the store lock, wait for the writer or call indicators.
- The startup history-preload worker is the only history publisher. It publishes validated 5m provider rows and 15m aggregates made from complete real 5m constituents, tagged `FYERS_HISTORY_BOOTSTRAP`.
- Live and history provenance remain separate. Live builder data wins for a matching timestamp. A new feed generation removes stale same-session live rows for that symbol across all three timeframes while retaining history rows.
- Rolling indicators poll read-only per-symbol Candle Store revisions. Scanner preparation, strategy candle reads, intraday history access, candle integrity classification, Data Feed Quality, market-data audit, dashboard candle diagnostics and paper-position candle charts read from the store.
- Scanner preparation validates and synchronizes one consistent `read_bundle` result; the strategy scanner's index, VIX and equity intraday reads no longer fetch a second SQLite/history-cache candle series.
- Post-scan feed audit reads Candle Store diagnostics directly while retaining socket-owned transport and quote evidence. Rolling indicator values and status fail closed when the store is degraded.
- Store diagnostics use bounded summary reads under the store lock; scanner integrity and 15m synchronization consume the same atomic store bundle, avoiding a validation/read race.
- The socket module's private candle working set remains builder-owned; it is not exposed as a downstream candle read model. The opt-in legacy recovery utility is cache-only and cannot publish into Candle Store.
- Candle Construction now renders the per-symbol publication chain for 1m/5m/15m: builder output timestamp/count → non-blocking queue submission → writer acknowledgement of the actual committed output timestamp and publication lag → stored live row timestamp/provenance/ingest time. It also exposes store worker health, queue depth, overflow latch, queue-rejected/store-stopped publication attempts, rejected/inserted/corrected/duplicate counts, and timestamp mismatches.
- Publication receipts are written by the producer without acquiring the Candle Store lock; the writer acknowledges the matching publication ID after its serialized store transaction. This is source-integrated; live timing and dashboard rendering still require local runtime verification.
- The construction page binds its per-symbol rows to the socket snapshot's structured `per_symbol` objects (not the API's symbol-name-only list), so candle and publication-chain fields are available to each row.
- The old rolling builder-update buffer, rolling publisher queue, socket-owned history candle cache, `candle_snapshot`, `history_bootstrap_snapshot` and `record_history_bootstrap` paths were removed.
- Data Feed Quality now requires a healthy store, live 5m coverage for the expected universe and live 15m coverage for equities plus NIFTY 50 (India VIX remains exempt). History fallback cannot satisfy live readiness. Store overflow or writer failure blocks scanner readiness.

### Explicit limitations / verification still required

- Candle Store is in-memory and is rehydrated by the startup history preload after process restart; it is not a durable candle database.
- Publication overflow is latched as DEGRADED and fails closed. There is no in-process automatic replay/reconciliation path for a dropped live batch; restart and a fresh preload/socket generation are currently required to rebuild a clean store.
- Source-level inspection does not prove queue timing, thread scheduling, candle parity, numerical indicator parity, API/UI rendering, or that the protected socket/candle path has no runtime regression.
- Required tests remain pending by operator instruction. Do not report this integration as runtime-validated or test-passing until the user authorizes and the required evidence is collected.
