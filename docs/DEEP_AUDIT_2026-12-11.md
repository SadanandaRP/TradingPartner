# TradingPartner Deep Audit — 2026-12-11

> Historical audit snapshot. The findings below describe the source and CI state inspected on 2026-12-11; they are not a statement of the current 2026-12-16 implementation. See the current-status addendum at the end.

## Scope and evidence

Audited `main` at commit `7eb13db4dad3f98271744779fd05232b26e720f5`. This was a source-level and CI-log audit, not a local Windows runtime test, live FYERS API certification or complete dead-code analysis.

## Verification result at the time

The push workflow then reported FAIL: 857 passed and 5 failed. Those historical test names/results are retained below for audit traceability; they must not be interpreted as the current CI state.

1. `tests/test_fyers_data_socket.py::test_strategy_history_uses_validated_local_session_bars` — expected 900 candles, observed 250.
2. `tests/test_fyers_history_integrity.py::test_stale_socket_refresh_preserves_cached_current_session_opening_prefix` — retained rows differed from expected.
3. `tests/test_fyers_history_integrity.py::test_confirmed_5m_gap_triggers_one_bounded_1m_backfill_and_rebuild` — recovery returned false.
4. `tests/test_scanner_regressions.py::test_candidate_15m_snapshot_uses_per_symbol_observation_time` — stale test helper name.
5. `tests/test_stock_universe_config.py::test_dashboard_universe_panels_do_not_use_a_hardcoded_50_fallback` — expected frontend marker absent.

## Architecture and issues observed at the time

The earlier audit described a historical bootstrap worker, scanner-side history behaviour and incomplete reconnect orchestration. Those observations predate the current startup preload and rolling-indicator implementation. The original REST accounting and recovery discussion is retained as historical context only; do not use its approximate request totals as current request telemetry.

## Dead-code cleanup status at the time

No source files or functions were deleted during that audit. Repository-wide reference analysis was not complete, so no unused-code claim was made.

## Current-status addendum — 2026-12-16

The current `main` head inspected for this documentation update is `60b2cc90ae2be4b0103004625d0db539db28a3f8`.

The current implementation differs materially from the 2026-12-11 snapshot:

- App startup acquires a single-instance OS process lock, initializes the database and resets ephemeral FYERS history cache state before starting workers. Paper positions, journal, risk state and operator configuration are not deleted by this history reset.
- A dedicated startup history-preload worker owns fresh daily and 5-minute history requests. It loads 35 calendar days of daily data and a 23-calendar-day 5-minute request window, validates per-symbol history, and persists the result locally.
- The scanner reads preloaded history and does not dispatch historical-candle REST requests during scan cycles. Quote/depth requests are a separate data path.
- Current-session candle construction remains socket-owned and sequential: observed ticks -> 1m -> 5m -> 15m. No synthetic candles are created.
- A separate bounded-queue rolling-indicator worker calculates 5m EMA20, ATR14, VWAP and RVOL20, plus 15m conventional Wilder ADX14. It consumes detached completed-candle snapshots and does not call FYERS.
- The scanner is scheduled every 300 seconds. The paper guardian monitors strategy-managed positions approximately every five seconds.
- Paper risk constants currently include 2% risk per trade, 6% daily loss limit, 4% combined active stop risk, two open positions, three daily losses, 98% cash utilization, 2% participation and a 2R minimum reward/risk. Starting capital must be configured through `PAPER_STARTING_CAPITAL`.
- Paper sizing is cash-funded at 1×. No 3×/4× MIS leverage simulation is currently implemented.
- Shutdown now checks worker lifecycles and retains the process lock if workers remain active.

This addendum is a source inspection, not a runtime validation. No tests were run as part of the documentation update. The 2026-12-16 commit above was inspected; the five failures listed in the historical section have not been reclassified here as fixed or current without a fresh CI run.


## Risk-control review addendum — 2026-12-17

The earlier review sequence focused on per-trade risk, daily loss, active stop exposure and losing-trade counts. It failed to reconcile the complete portfolio-level loss-control plan against the executable paper-entry path, so weekly loss protection was missed until it was raised explicitly. This was a review gap.

The weekly controls have since been added to the current paper risk path:
- 5.00% weekly loss warning (journaled; no automatic size reduction).
- 8.00% weekly hard halt on new paper entries through the end of the ISO week.
- Weekly baseline/state persisted in SQLite, with restart continuity and a new baseline at the next ISO week.
- Existing positions remain managed by the guardian; the weekly halt is not a force-liquidation command.

The separate three-consecutive-loss halt currently counts across sessions. It does not automatically reset with the weekly baseline.

**Outstanding:** A peak-to-trough equity drawdown/high-water-mark halt is not verified in the current entry path and must be treated as NOT IMPLEMENTED. A daily loss limit and weekly loss limit do not replace a peak-equity drawdown control.

For future reviews, use the portfolio loss-control checklist in `docs/PAPER_TRADING_VALIDATION.md`. Trace every control from config through risk assessment and the final serialized broker transaction, then verify persistence, reset rules, journal events and guardian interaction. Do not equate a helper, config constant or document statement with executable enforcement.

This addendum records the review gap and current source-level status. It is not runtime validation. No tests were run for this documentation update.
