# TradingPartner v21.9

Local-first NSE market-research and governed paper-execution dashboard. FYERS is used as a read-only market-data provider. Strategy signals can create simulated positions in the local paper ledger after the independent paper-entry checks pass; the application does not submit broker orders.

## Safety boundary

- Runtime is restricted to `APP_ENV=LOCAL_DEV_ONLY`, `PAPER_ONLY=true`, loopback host `127.0.0.1`, and port `8501`.
- `LIVE_ORDER_PLACEMENT_ENABLED` is hard-disabled in application settings. No broker order placement is implemented.
- FYERS authentication, quotes, depth and history are read-only. Never commit app secrets, access tokens, OAuth codes, Fernet keys or other credentials.
- Paper positions and fills are local simulations, not broker orders or evidence of profitability.
- Paper MIS sizing is simulated with a hard 4× leverage ceiling and 25% minimum margin reserve. This is not a claim that FYERS grants 4× on every symbol; actual broker margin and order-level MIS eligibility are not verified. Paper entries do check the daily FYERS NSE-CM master for active trade status, EQ series, ASM/GSM flags and published circuit prices, but this is not an intraday exchange surveillance feed. Existing legacy paper positions retain a conservative 1× margin reservation; new positions persist their 4× simulation factor.
- The app fails closed when required data, session, clock, instrument, journal, kill-switch or portfolio-risk checks fail.

## Run on Windows

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
python .\launch_pc_app.py
```

Open http://127.0.0.1:8501. Tests can be run with `pytest -q`; a code or documentation commit alone is not a test result.

## Equity universe

`STOCK_UNIVERSE_SIZE` in the local `.env` selects 1–50 equities from the maintained NIFTY 50 roster (default 50). NIFTY 50 and India VIX are additional index instruments and are not included in that equity count. The configured value is validated against the available roster; invalid values fail startup rather than silently falling back. Restart after changing it.

## FYERS read-only connection

1. Create/use a FYERS non-trading app. Configure the redirect URI exactly as `http://127.0.0.1:8501/api/fyers/callback`.
2. Put `FYERS_APP_ID`, `FYERS_APP_SECRET` and `FYERS_REDIRECT_URI` in the local `.env` only.
3. Restart the application and connect through the dashboard.
4. The access token is held in process memory; it is not persisted to disk or exposed to the browser. Re-authentication may be required after expiry or restart.

The read-only API exposes FYERS connection status and quote endpoints under `/api/fyers`. Do not expose the local server to the public internet.

## Startup and market-data lifecycle

1. The application acquires an OS-level single-instance lock beside the configured SQLite database.
2. It initializes the database and clears ephemeral historical market-data caches from the prior process. Durable paper positions, journal records, risk state and operator configuration are not deleted by this market-history reset.
3. It starts the Candle Store writer first, then the paper guardian, rolling-indicator worker and startup coordinators. After successful FYERS authentication, the WebSocket, candle-construction pipeline and history preload start independently at the next future 5-minute wall-clock boundary.
4. The preload fetches fresh provider history for the configured equities and index context: daily history (35 calendar days) and 5-minute history (23 calendar-day request window for equities/index context). It validates prior-session coverage, including the trailing 20 expected NSE sessions for 5-minute data, then publishes validated 5-minute history and its real 15-minute aggregation into Candle Store with explicit history provenance. Per-symbol failures remain visible; a single equity history failure is not a blanket scanner block.
5. Intraday scanner, integrity, rolling-indicator and candle-diagnostic reads come from Candle Store. Daily history remains in the local preload database. The scanner does not dispatch historical-candle REST requests. Quote/depth checks remain separate market-data operations.
6. Current-session candles are built only from observed FYERS socket ticks: 1-minute candles, then 5-minute candles, then 15-minute candles in sequential passes. Completed rows are handed off to Candle Store through a bounded non-blocking queue; the socket/candle builder never waits for store processing. No synthetic candles are created. Historical provider candles remain provenance-separated from socket-built current-session candles.

Startup preload is asynchronous: the worker is launched before the scanner worker, and symbols can continue warming after scanner startup. Index context and instrument metadata are checked separately from individual equity readiness.

Global Data Feed Quality remains `DEGRADED` until the bucket builder reports `initial_15m_builder_pass_complete=true` for the current feed generation. This means the initial 15m pass has attempted every symbol with eligible completed 1m source data; it is not a claim that all symbols produced usable 15m candles. The separate `initial_15m_construction_complete` diagnostic reports actual output coverage. Missing or failed symbols remain visible in `initial_15m_symbols_missing` and are blocked by their own per-symbol readiness checks, not by a universe-wide symbol-count gate.

## Canonical Candle Store

`services/candle_store.py` is the single downstream source for completed 1m, 5m and 15m candles and their rolling indexes.

The socket module's private candle working set remains owned by the protected 1m → 5m → 15m builder. It is not a downstream read source; all consumers use Candle Store.

- The live candle builder publishes completed rows only. Its publication call is bounded and non-blocking; it does not acquire the store lock, wait for the writer, or run indicator/integrity work.
- The startup history-preload worker is the only provider-history writer. It publishes validated 5m rows and real 15m aggregates tagged `FYERS_HISTORY_BOOTSTRAP`.
- All other processes receive detached read-only copies. Scanner preparation, rolling indicators, integrity checks, API feed readiness, dashboard diagnostics and paper-position candle charts cannot mutate the store.
- Live builder rows retain their candle provenance and are tagged separately from history ingestion. A live row takes precedence over a history row at the same timestamp.
- Duplicate/corrected rows are handled by the single store writer. A feed-generation change invalidates stale same-session live rows across all three timeframes while preserving historical warm-up.
- The store contains completed candles only; forming candles remain owned by the live builder and are never represented as completed store rows.
- Queue overflow or writer failure latches the store as DEGRADED and blocks Data Feed Quality. No missing batch is silently treated as complete.

## Rolling indicators

A separate worker polls full read-only Candle Store revisions and calculates indicators asynchronously. It does not call FYERS, read socket candle caches, or run in the socket callback. The worker seeds from history rows in Candle Store and calculates:
- EMA20, ATR14, session-reset VWAP and RVOL20 from completed 5-minute candles.
- Conventional Wilder ADX14 from completed 15-minute candles.

Indicator snapshots are diagnostic inputs, not independent entry authorization. Non-READY values are not displayed as valid indicator readings. The strategy must still pass its candidate-level and final paper-entry checks.

## Scanner and paper risk

- Automatic scanner cadence: 5 minutes (300 seconds), single-flight.
- Intraday scanner history comes from Candle Store; daily context comes from the startup preload cache. Per-symbol missing history is diagnosed rather than triggering scanner-side historical REST calls.
- Each symbol is evaluated independently where valid data is available. Missing or rejected symbols are reported as skips and do not automatically invalidate other symbols.
- Strategy signals are proposals. The paper broker performs a separate serialized final check before creating a local simulated position.
- Current live paper limits in `services/paper_risk_config.py`: 2.00% equity risk per trade; 6.00% daily loss limit; 5.00% weekly warning (alert only); 8.00% weekly hard halt; 4.00% combined active stop-risk limit; configured open-position limit from `PAPER_MAX_OPEN_POSITIONS` (default 2; any positive whole number is accepted by the parser); maximum 3 daily losses; 98% simulated MIS margin-utilization cap; 2% participation cap; minimum 2.00R reward/risk. These live paper limits are distinct from historical replay's position-scaled weekly/drawdown limits and 20% minimum risk-utilization floor.
- Weekly P&L includes closed net results plus executable-side mark-to-market P&L and estimated exit charges for open positions. The weekly baseline and halt are persisted in SQLite; the 5% threshold warns without reducing risk, and the 8% halt blocks new entries until the next ISO week. Existing positions remain under guardian management.
- Starting paper capital is read from `PAPER_STARTING_CAPITAL`; it has no silent code default. Configure it in the local `.env`.

- `PAPER_MAX_OPEN_POSITIONS` is the environment-controlled paper slot limit (default 2). The parser accepts any positive whole number and rejects malformed, zero, or negative values. The validated `MAX_OPEN_POSITIONS` value is consumed by the preliminary risk API, strategy entry policy and serialized paper broker. A caller cannot widen the configured limit with a per-call override; mismatched overrides are rejected with the stable `MAX_OPEN_POSITIONS_EXCEEDS_CONFIGURED_LIMIT` reason. The default remains 2 unless deliberately changed in the local `.env`; restart the app after changing it. Historical replay reads this same configured slot count but applies its own position-scaled replay risk policy; it does not change live paper risk thresholds.
- Structural stop distance is constrained to at least `max(ATR14, 0.45% of entry)` and at most 1.50% of entry. Both preliminary strategy risk validation and final broker validation enforce the symbol-specific distance; cost-inclusive position sizing and portfolio-risk checks remain separate.
- Paper MIS sizing uses a simulated 4× maximum gross-notional multiplier. The 98% utilization cap applies to reserved margin, not gross notional. Daily security controls are sourced from the FYERS symbol master; broker-specific MIS margin and intraday changes to exchange surveillance/circuit conditions remain unverified.

The paper guardian checks strategy-managed open positions every 5 seconds using detached Quote Snapshot Store observations. Routine guardian monitoring does not dispatch FYERS REST quote/depth requests. A missing or invalid exit quote does not get replaced with a synthetic price; unavailable or insufficient executable depth is handled according to the documented retry/fallback policy.

## Candle recovery

`FYERS_CANDLE_RECOVERY_ENABLED=false` by default. The separate bounded recovery coordinator is opt-in and is not part of the normal socket candle-construction path. No automatic gap repair should be inferred from a socket reconnect. Gaps remain visible; no synthetic candles are created.

## Portfolio risk-control status

Current entry protections include 2% per-trade risk, 4% combined active stop risk, 6% daily loss, three daily losing trades, three consecutive losing trades, a 5% weekly warning and an 8% weekly new-entry halt. The consecutive-loss count spans sessions; it is separate from the weekly reset. Weekly halts do not liquidate existing positions.

A persistent peak-equity drawdown circuit breaker is implemented in source with a configurable 10% default threshold, MTM/cost-aware equity and a final broker recheck; it remains **NOT RUNTIME-VERIFIED** until authorized tests and operational evidence are collected. A stored strategy target is a runway reference only; reaching it does not independently close a position. See [Strategy engine](docs/STRATEGY_ENGINE.md), [Architecture](docs/ARCHITECTURE.md) and [Paper validation](docs/PAPER_TRADING_VALIDATION.md).

## Automated regression coverage

The GitHub Actions paper-readiness workflow runs focused paper MIS/execution regressions before the broader test, coverage, scanner-performance and readiness stages. The focused command explicitly includes `tests/test_paper_risk_config.py` and `tests/test_risk_position_limit.py` alongside execution-policy and paper-broker limit tests. A failed focused stage prevents later readiness stages from running; a commit or documentation update is not evidence that CI passed. Check the latest [GitHub Actions run](https://github.com/SadanandaRP/TradingPartner/actions/workflows/tests.yml) for the current result.

## Evidence and release status

The app includes local paper journaling, market-sample capture, session evidence, research utilities and release-gate tracking. These are not equivalent to independently validated performance, broker reconciliation or production readiness. All 22 release gates remain NOT_EVIDENCED until the required real evidence and independent reviews exist. Live orders remain disabled.

See [Architecture](docs/ARCHITECTURE.md), [Strategy engine](docs/STRATEGY_ENGINE.md), [Scanner policy](docs/SCANNER_POLICY.md), [Paper validation](docs/PAPER_TRADING_VALIDATION.md), [Historical replay correctness](docs/HISTORICAL_REPLAY_CORRECTNESS.md), [Codebase implementation reference](docs/CODEBASE_REFERENCE.md), and [Release gates](docs/RELEASE_GATES.md).


## Architecture and validation status

The [historical replay correctness audit and runbook](docs/HISTORICAL_REPLAY_CORRECTNESS.md) records the source-level portfolio/accounting, sensitivity, and parallel/sequential review, plus the evidence required from the next replay. It explicitly distinguishes source review from runtime certification. Live scanner and protected market-data paths are outside that document's scope.


## Historical replay policy (separate from live paper)

The historical replay uses a separately versioned policy in `services/historical_replay_policy.py` (current policy version: `historical-replay-minimum-risk-utilization-20pct-policy-v43`). Current baseline regime score floors are STRONG_BULLISH 78, WEAK_BULLISH 82, STRONG_BEARISH 80 and WEAK_BEARISH 95. Candidate generation intentionally retains a score-70 superset; the baseline replay applies the recorded regime-specific threshold when selecting trades. Score-only sensitivity remains 70/75/80/82.

The historical-only initial structural stop uses a 0.85×ATR14 buffer, a minimum distance of max(ATR14, 0.60% of entry), and a 1.50% maximum. Historical SHORT triggers additionally require the full trigger-candle range to be no greater than 1.35×ATR14. The historical minimum risk-utilization floor is **20%** of the individual 2% risk budget, calculated from final cost-inclusive stop risk after quantity caps. Below 20% is rejected; exactly 20% passes; quantity is never increased to meet the floor. This floor does not apply to live paper execution.

Historical replay is limited to three parallel per-symbol workers; portfolio simulation remains centralized. Its position-dependent aggregate active-stop-risk, weekly warning/lock and peak-drawdown thresholds scale with the effective configured replay slot count. See [Historical replay correctness](docs/HISTORICAL_REPLAY_CORRECTNESS.md) for the complete policy, execution sequence, limitations and evidence requirements.
