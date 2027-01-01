# Historical Replay Correctness Guide

Last updated: 2027-01-01 (IST)

## Authority and scope

This document describes the current historical replay implementation. The source code is authoritative; this document is a navigation and verification guide, not a second independent policy configuration.

- Current strategy authority: `GOLD_MASTER_V2.0`.
- Policy version constant: `gold-master-v2.0-historical-only`.
- Scope: historical replay only.
- Do not use this document to change or infer live scanner, paper execution, or shared live-path behavior.
- Do not modify FYERS WebSocket/socket locks, tick processing, live candle construction, Candle Store publication, Quote Snapshot Store, live scanner, or paper/live execution as part of historical replay work.
- Do not synthesize candles, bridge missing bars, select a winner between conflicting OHLCV observations, or silently substitute missing data.
- Preserve chronological per-symbol evaluation, bounded parallelism, deterministic merge ordering, and centralized portfolio simulation.

The previous revision contained obsolete policy v43 thresholds, legacy sensitivity/research stages, and an old code HEAD. Those descriptions are withdrawn and must not be used to configure or interpret current replay runs. Current policy must be read from `services/historical_replay_policy.py` and `historical_policy_snapshot()`; Gold Master signal logic is implemented in `services/historical_gold_master_v2.py`.

## Current implementation map

| Layer | Primary source | Responsibility |
|---|---|---|
| Replay orchestration | `services/historical_validation_worker.py` | History acquisition, calendar checks, coverage, replay orchestration and report publication |
| Broker history adapter | `services/fyers_history.py` | Historical provider/cache retrieval and OHLCV validation |
| Strategy policy | `services/historical_replay_policy.py` | Replay-owned configuration, policy snapshot and simulator arguments |
| Gold Master strategy | `services/historical_gold_master_v2.py` | Point-in-time market regime, per-symbol candidate generation and diagnostics |
| Historical simulation | `services/historical_replay_simulator.py` | Central portfolio, risk, order-fill approximation, position lifecycle and accounting |
| Calendar | `services/exchange_calendar.py` | NSE sessions, holidays and special-session inputs |
| Candle continuity | `services/historical_candle_continuity.py` | Expected-bar continuity and gap handling |
| Validation facade | `services/historical_validation.py` | Historical signal-generation entry point and reporting helpers |

## Current Gold Master v2.0 policy snapshot

The following is a readable summary of the current `historical_policy_snapshot()`. The returned snapshot is the authoritative runtime record; values derived from environment/configuration must be captured with every replay.

### Market regime and directional alignment

- Benchmark: NIFTY 50.
- LONG requires NIFTY close above VWAP and completed 15-minute EMA20 above EMA50.
- SHORT requires NIFTY close below VWAP and completed 15-minute EMA20 below EMA50.
- NIFTY 5-minute ADX14 minimum: 20.
- NIFTY 5-minute ATR14 floor: `max(12.0, 0.85 × SMA(ATR14, 50))`.
- NIFTY ER10 minimum: 0.35.
- Maximum VWAP crosses since 09:45: 3.
- Stock regime requires NATR at least `max(0.12%, 0.85 × 20-day median NATR)`, RVOL20 at least 1.25, 5-minute ADX14 at least 22, and ER10 at least 0.35.
- Stock opening-range, VWAP-side, pullback-side, relative-strength and sector alignment checks are directional.
- LONG candidates must align with bullish regimes; SHORT candidates must align with bearish regimes. This is intentional policy.

### Impulse, pullback and trigger

- Impulse span minimum: 2.0 ATR.
- At least two expanding directional candles are required.
- Impulse peak maximum age: 15 bars.
- LONG retracement zone: 0.382–0.50; SHORT retracement zone: 0.236–0.50.
- Invalidation close boundary: 0.618.
- Zone-entry maximum: 6 bars; maximum bars inside zone: 3; maximum bars from peak to trigger: 8.
- Trigger range minimum: 0.75 ATR; trigger body minimum: 50%.
- LONG close location minimum: 70%; SHORT close location maximum: 30%.
- Execution convention: next 5-minute bar open.

### Initial stop, sizing and portfolio controls

- Initial stop is based on the pullback swing extreme with a 0.40 ATR buffer and adverse ₹0.05 tick rounding.
- Minimum stop distance: 1.0 ATR; maximum: 1.8 ATR.
- Position count is configuration-derived. Do not assume a fixed number of slots.
- Risk, slot capital, margin, leverage, utilization and aggregate active stop-risk limits are calculated from the active historical policy and effective configured slot count.
- The current policy snapshot describes a 4.0× simulated MIS ceiling, 25% margin fraction, minimum 10 shares, minimum gross notional ₹25,000, minimum actual risk `max(₹250, 0.35 × dynamic risk budget)`, and a maximum round-trip cost of 12% of actual risk.
- The policy also includes a minimum cash buffer, maximum two new entries per 5-minute bar, at most one entry per sector per 15 minutes, and daily kill switches based on realised R and consecutive true losses.
- Do not infer a fixed aggregate risk cap from a historical default. Read the effective slot count and the generated policy snapshot for the run.

### Circuit guard, early exits and trailing stop

- The initial dynamic-band guard uses a 10% band and requires at least 1.5% distance from both boundaries.
- It is checked at signal-candle close and next-bar entry open; it is conservative and fail-closed rather than a reconstruction of historical per-security flex events.
- Early exits include structural-close and stagnation conditions, evaluated on completed-bar close and executed on the next bar open.
- Trailing protection is tiered by peak R, ratchets monotonically, uses a minimum improvement of `max(0.25 × R-points, ₹0.15)`, rounds to ₹0.05 ticks, and activates from the next 5-minute bar.
- No live paper-guardian behavior should be imported into the historical simulator.

## Historical data integrity and recovery

- Daily and 5-minute data are acquired in chunks. Failed recent chunks must not prevent independent older chunks from being attempted.
- Daily history coverage is checked by expected NSE session. Missing sessions are requested individually through the bounded retry path.
- The initial daily fetch is not persisted as a validated complete cache before worker-level coverage checks. A partial provider response can be inspected for genuine observations, then missing sessions are recovered.
- A daily session is accepted only when its own coverage validator passes. Unavailable sessions remain missing; no synthetic daily candle is created.
- Exact duplicate same-session OHLCV observations may be collapsed. Conflicting same-session observations are quarantined; neither version is selected.
- 5-minute recovery uses targeted gap recovery. Conflicting timestamps are excluded rather than resolved by choosing a provider revision.
- Cache persistence is permitted only after the applicable full-window validation succeeds.
- Invalid rows, conflicts, missing sessions/bars and recovery failures must remain visible in diagnostics.
- An incomplete dataset must not be represented as complete merely because some candles were returned.

## Execution and reporting flow

1. Resolve the requested evaluation period, symbol universe, calendar years and required warm-up range.
2. Retrieve daily, 5-minute, index and sector context independently, recording request errors and coverage.
3. Validate OHLCV, timestamps, NSE session membership, duplicates, conflicts and continuity.
4. Prepare indicators using chronologically available completed candles; reset/fail closed at gaps where the indicator contract requires continuity.
5. Build point-in-time NIFTY and sector context.
6. Generate Gold Master candidates chronologically per symbol. Preserve per-symbol diagnostics and deterministic candidate ordering.
7. Merge symbol results in original universe order. Worker-pool failure must discard partial parallel results before sequential fallback.
8. Pass the combined candidate set to the centralized historical portfolio simulator.
9. Publish trade ledger, equity/risk data, coverage diagnostics, policy snapshot and limitations.

The simulator's OHLC execution is an approximation. It cannot establish actual bid/ask, market depth, queue position, partial fills, intrabar event order or real broker execution prices. Any unresolved position or missing exit evidence must remain explicitly identified.

## Verification standard

Use these statuses in audit reports:

- **PASS** — the stated check was performed and passed.
- **FAIL** — a defect was identified.
- **BLOCKED** — the check could not be completed.
- **NOT RUN** — the check was not performed.
- **NOT APPLICABLE** — the check does not apply.

A source inspection is not a runtime test. Do not mark syntax, unit, integration, end-to-end, provider, or replay checks as PASS unless they were actually run and their evidence retained.

Required checks for a full release assessment:

- Static/syntax and import validation in the supported Python environment.
- Unit and integration verification of history validation, coverage recovery, strategy rules, sizing and accounting.
- Boundary cases: empty and partial provider responses, unavailable sessions, duplicate/conflicting OHLCV, malformed timestamps, calendar gaps, retry exhaustion, cancellation, and interrupted recovery.
- Invariant checks: no synthetic candles, no conflicting-row winner selection, no future data in point-in-time decisions, no duplicate candidate/trade identity, no risk-limit bypass, and no live-path access.
- Regression against a known-good historical baseline with identical data, configuration and code version recorded.
- Independent review of the final diff and all failure paths.
- Controlled historical replay and reconciliation of candidate evidence, trade ledger, costs, equity and risk.

Do not write or run tests, execute a replay, or alter code/configuration unless separately authorized. Never claim the application is 100% defect-free; report the exact assurance level and all unverified areas.

## Run evidence and acceptance checklist

Preserve the following for each controlled replay:

| Evidence | Required content |
|---|---|
| Run identity | Run ID, code commit, dates, timezone, starting capital, effective configuration and cost assumptions |
| Universe and data | Requested/eligible/excluded symbols, exclusion reasons, per-symbol coverage, missing chunks and calendar provenance |
| Candidate ledger | Symbol, signal/trigger timestamp, side, regime, score, required conditions, input evidence and rejection reason |
| Portfolio ledger | Entry/exit timestamps and prices, quantity, stop history, exit reason, costs, gross/net P&L, realised R and unresolved status |
| Equity and risk | Capital progression, open positions, margin, active stop risk, daily controls and drawdown marks |
| Diagnostics | Rejection counts, missing-data reasons, recovery attempts, errors and accounting reconciliation |

Acceptance requires every executed trade to map to an eligible candidate and the documented next-bar convention; every closed trade to reconcile gross P&L, itemised costs and net P&L; and all open/unresolved positions to be separately reported. A matching final P&L alone is insufficient evidence of correctness.

## Known limitations that must remain disclosed

- No timestamped historical NSE dynamic-band flex events or effective-dated per-security price-band classifications are loaded; the dynamic-band guard is conservative, not exact historical reconstruction.
- Archived broker margin-sync results and temporary symbol-level MIS blocks are unavailable.
- Effective-dated historical NIFTY constituent membership is unavailable.
- Sector-index mappings and sector assignments are snapshots, not effective-dated historic classifications.
- OHLC data cannot establish actual executable fills, spread, depth, queue priority, market impact or intrabar event ordering.
- Drawdown based on completed 5-minute marks is not maximum intrabar equity drawdown.
- Parallel/sequential runtime parity and end-to-end replay correctness require actual controlled execution; source structure alone does not prove them.

## Audit change record

- 2027-01-01: Corrected the daily history chunk failure diagnostic so failed initial daily requests are counted as failed chunks when targeted recovery does not complete the chunk.
- 2027-01-01: Removed the ineffective `return_incomplete_for_replay` argument from daily recovery requests; the history adapter only supports that behavior for 5-minute resolution.
- 2027-01-01: Replaced stale v43 policy, sensitivity and research-stage descriptions with the current Gold Master v2.0 source-of-truth guide.
- No tests, syntax checks, application runs or historical replay were executed as part of these changes.
