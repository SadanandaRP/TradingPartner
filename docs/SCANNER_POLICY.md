# Scanner policy and data-readiness model

## Universe and availability

The equity universe is controlled by `STOCK_UNIVERSE_SIZE` (1–50, default 50) from the maintained NIFTY 50 roster. NIFTY 50 and India VIX are additional index instruments. Universe counts are configuration-driven.

The scanner is availability-driven. It evaluates configured symbols for which the required instrument metadata, market context, candles and candidate data are valid. Missing, stale, inactive or invalid data is reported against the affected symbol. One symbol's failure must not silently remove it from the decision ledger or prevent other eligible symbols from being evaluated.

## Historical data ownership

- `services/scanner_history_preload.py` owns historical candle REST requests at startup.
- It requests 35 calendar days of daily history and a fresh 23-calendar-day window of 5-minute history for the configured equities and index context.
- 5-minute history is checked against the trailing 20 expected NSE sessions. Daily history must include sufficient prior sessions and the latest expected previous session.
- Validated candles are persisted to local SQLite. The process-start reset clears the prior process's history cache before the new preload.
- Scanner code reads cached history only. It must not add historical REST calls to the scan loop.
- Quote/depth REST operations are separate from historical-candle requests and are not part of the scanner scan loop or routine paper-guardian monitoring. The guardian worker reads detached L1/L2 observations from Quote Snapshot Store; any REST use by a separate explicit endpoint must remain separately authorized, quota-governed and outside the protected socket callback.

## Global readiness versus candidate readiness

Global Data Feed Quality represents shared transport/feed health; it is not a proxy for every symbol having complete history or every candidate being entry-eligible. Candidate history, quote, depth, strategy and risk checks are performed at the appropriate per-symbol/final-authority stage. A failed symbol receives an explicit skip/rejection reason. Do not convert per-symbol gaps into synthetic candles or a universal scanner block.

## Candle and recovery policy

Current-session candles are constructed from observed FYERS WebSocket ticks using the bucket-based 1m -> 5m -> 15m pipeline. The 5m builder requires five completed 1m constituents; the 15m builder requires three committed completed 5m constituents from Candle Store. Historical provider candles remain provenance-separated. No synthetic candles are permitted. The candle recovery coordinator is opt-in and disabled by default (`FYERS_CANDLE_RECOVERY_ENABLED=false`); reconnect does not mean automatic history repair.

## Market regime and hysteresis

Only `STRONG_BULLISH`, `WEAK_BULLISH`, `STRONG_BEARISH` and `WEAK_BEARISH` may produce new signals, and only when `entries_allowed` is explicitly true. `SIDEWAYS`, `HIGH_VOLATILITY`, `ABNORMAL_MARKET`, incomplete market context and missing/stale breadth or VIX evidence block all new signals. A directional regime must also be confirmed on two distinct completed 15-minute bars by the persisted hysteresis guard; the first observation is diagnostic only and cannot authorize a signal.

## Decision ledger

The all-symbol decision ledger should retain the union of requested/configured symbols, coverage skip keys, symbol diagnostics and returned outcomes. If a symbol has no outcome row, expose it as an explicit skipped/diagnostic row rather than dropping it. Signal, watchlist-only, skipped and ranked outcomes are distinct states. Every row must remain research/paper-only and must not imply broker execution.

## Candidate and final entry controls

A strategy signal is only a proposal. The paper broker performs an independent final serialized validation before a local simulated entry. Operational, quote/depth, session, kill-switch, journal and risk failures must reject the candidate with a recorded reason. Never weaken a gate to improve scan coverage or dashboard status.
