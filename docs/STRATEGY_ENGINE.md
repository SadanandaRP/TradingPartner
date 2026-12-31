# TradingPartner strategy engine

## Role and safety boundary

The strategy engine evaluates market data and proposes research signals. It does not place broker orders and does not itself authorize a paper position. The separate paper broker performs the final serialized paper-entry checks. FYERS remains read-only and live order placement is hard-disabled.

## Market data and timeframe flow

- Configured universe: 1–50 NIFTY 50 equities (default 50), plus NIFTY 50 and India VIX index context.
- Startup preload supplies fresh 5-minute and daily provider history. Validated 5m history and real 15m aggregates are ingested into Candle Store; the scanner reads intraday candles from its read-only interface and daily context from local persisted history. Historical-candle REST calls do not run inside scanner cycles.
- Current-session 1-minute candles are built from observed FYERS WebSocket ticks. The bucket-based builder performs ordered, non-overlapping passes: a closed 5-minute bucket requires exactly five expected, completed 1-minute constituents; a closed 15-minute bucket requires exactly three expected, committed completed 5-minute Candle Store constituents. The 15-minute builder reads committed 5-minute rows back from Candle Store. Forming or incomplete buckets are not published as completed; no synthetic candles are created.
- Strategy research uses completed 5-minute bars for entry structure and completed 15-minute bars for higher-timeframe confirmation/ADX context. Forming candles are not treated as completed.

## Indicators

The separate rolling-indicator worker polls Candle Store revisions and publishes diagnostic indicator values:
- EMA20: 5-minute close series, SMA seed followed by EMA recurrence.
- ATR14: 5-minute true range with Wilder smoothing.
- VWAP: 5-minute typical-price/volume accumulation reset by IST session date.
- RVOL20: current 5-minute volume divided by the average of the preceding 20 completed 5-minute bars.
- ADX14: 15-minute conventional Wilder calculation. Directional movement and true range are Wilder-smoothed before DI/DX; ADX is seeded and smoothed from DX.

The indicator worker is asynchronous and reads detached completed rows from Candle Store, including history-provenanced warm-up data. It does not call FYERS, mutate the store or block the socket. A WARMING/ERROR snapshot is not a valid numeric signal; indicator status does not bypass scanner or paper-entry gates.

## Signal setup and scoring

- Entry/setup timeframe: 5 minutes. Higher-timeframe trend-strength confirmation: 15-minute ADX14.
- Impulse: 3–5 consecutive candles in one direction.
- Pullback: 1–4 consecutive candles immediately after the impulse.
- Pullback retracement must be 25–60% of the impulse range, measured to the deepest pullback extreme.
- Trigger: latest completed 5-minute candle must confirm the impulse direction and close beyond the previous candle's high (long) or low (short).
- Trigger checks also require a non-zero range, ATR14 and VWAP availability, body at least 50% of range, close in the upper 30% (long) or lower 30% (short), and VWAP distance no greater than 2.2 × ATR14.
- ADX14 on 15 minutes must be at least 18.
- Minimum composite score: 75/100. Weights: ADX momentum 25%, dual relative strength 25%, time-of-day RVOL 20%, golden retracement 15%, candle conviction/spread 15%.
- Ranking: score descending, available runway R descending, then shorter pullback and shorter impulse.
- EMA20 is calculated and displayed but is not currently a hard entry filter in evaluate_setup().

## Initial stop-loss and target calculation

- Entry reference is the trigger candle close; the final paper fill uses the executable quote side (ask for long, bid for short).
- Initial long stop is placed below the pullback low by 0.5 × ATR14. Initial short stop is above the pullback high by 0.5 × ATR14.
- Stop distance must be at least max(ATR14, 0.45% of entry) and no greater than 1.50% of entry. If the structural stop is closer than the minimum, the engine widens it to the minimum and rounds adversely to the instrument tick; if the minimum exceeds the maximum, the candidate is rejected.
- The strategy checks nearby obstacles, the next ₹50 round-number level and remaining directional daily range (capped using 85% ADR).
- A candidate needs at least 2R of available runway. The calculated target is derived from the available runway and rounded to tick size. This is the target recorded with the paper entry.

## Position management and exit behavior

The paper guardian runs on an approximately five-second cycle for open strategy-managed paper positions. Its worker reads detached, freshness-limited L1 quote and L2 depth observations from the read-only Quote Snapshot Store, then passes those observations to the guardian. Routine guardian monitoring does not dispatch FYERS REST quote/depth requests. Exit decisions use executable-side prices: bid for a long position and ask for a short position. Quote/depth validity is checked before an exit.

### Protective and trailing stop

The guardian measures peak R after estimated round-trip trading costs and maintains a cost-aware protective stop. The current profit-lock ladder is:

| Cost-adjusted peak R | Profit level protected by the trailing stop |
|---|---:|
| Below 1.55R | No profit lock |
| 1.55R to below 2R | 0R |
| 2R to below 2.5R | 1.80R |
| 2.5R to below 3R | 2.15R |
| 3R and above | Peak R − 0.45R, with a minimum lock of 2.15R |

Further safeguards:
- The active guardian does not apply a fixed-percentage hard stop; the structural initial stop remains authoritative. The shared helper supports an optional hard stop only when a caller explicitly supplies `hard_stop_pct`.
- Stop prices are rounded conservatively to the instrument tick.
- A stop is only raised when the improvement is at least the greater of 0.25R or ₹0.15.
- Stop updates have a minimum three-second cooldown.
- The stop is never loosened.
- A breached existing or newly tightened stop can trigger an exit, subject to fresh executable quote/depth validation.

The lock levels are protective-stop calculations, not guaranteed realized returns. Slippage, gaps, unavailable quotes, exchange conditions and process/provider outages can change the actual exit.

### Take-profit (TP) status — important implementation distinction

The strategy calculates and stores a target price when creating a signal/paper position. The stored target is a reference for entry terms and runway validation only. Reaching that price does not trigger a guardian close. The 2R requirement is minimum available runway at entry, not a fixed take-profit. The guardian manages exits through protective/trailing-stop rules, prior-session recovery and end-of-day square-off, subject to fresh executable quote/depth and exit-capacity checks.

### Time-based exits and failure handling

- At or after 15:12 IST, the guardian attempts EOD square-off when clock health is valid.
- Positions carried from a prior IST session are handled as recovery/prior-session exits when clock health is valid.
- If clock health or the opening timestamp is invalid, time-based exits are unavailable; protective stop checks remain active.
- One position's quote or close failure is isolated and should not prevent management of other positions.
- Every exit requires a fresh, valid original L1 quote. A valid fresh L2 book is used for depth-aware execution; if L2 is missing or stale, the automatic exit reasons (`AUTO_STOP`, `EOD_SQUARE_OFF`, `RECOVERY_PRIOR_SESSION`) may use the explicitly labelled L1 paper fallback. If a fresh L2 book is present but cannot absorb the full position, the guardian blocks the exit and retries. Invalid/stale L1 never produces a fill.

## Current Phase-1 paper risk limits

Source: `services/paper_risk_config.py` and the paper broker.

| Control | Current code value |
|---|---:|
| Risk per trade | 2.00% of configured paper equity |
| Daily loss limit | 6.00% |
| Weekly loss warning | 5.00% (warning only; no size reduction) |
| Weekly loss hard halt | 8.00% (blocks new entries for remainder of ISO week) |
| Combined active stop-risk limit | 4.00% |
| Maximum open positions | 2 |
| Maximum daily losses | 3 |
| MIS margin utilization cap | 98% of paper equity |
| Maximum simulated MIS leverage | 4× (25% minimum margin reserve) |
| Participation cap | 2% of current 5m volume |
| Minimum reward/risk | 2.00R |
| Starting capital | Required from `PAPER_STARTING_CAPITAL`; no silent default |

Weekly loss is measured against a persisted weekly starting-equity baseline using closed net P&L plus executable-side mark-to-market P&L and estimated exit charges for open positions. At 5% the system records a warning only; it does not reduce position size or stop entries. At 8% it latches a new-entry halt until the next ISO week. The weekly state survives application restarts, and the guardian continues managing existing positions. The first risk evaluation in a new ISO week establishes the baseline; weekly state transitions are journaled.

The structural stop is independently rebuilt from the pullback extreme plus/minus 0.5×ATR, rounded adversely to the instrument tick. It must be at least max(ATR14, 0.45% of entry) and no wider than 1.50% of entry; if the minimum exceeds the maximum, the candidate is rejected. The scanner, shared executable-order contract and final Candle Store recheck must agree on the same stop. Paper MIS sizing is simulated at up to 4× gross notional with a 25% minimum margin reserve; the 98% utilization cap applies to reserved margin. Actual FYERS instrument-specific margin and MIS eligibility are not verified by this model.

## Portfolio loss-control inventory and review status

These controls address different failure patterns and must be reviewed together. A daily or consecutive-loss halt is not a substitute for a weekly loss limit or a peak-to-trough equity drawdown circuit breaker.

| Control | Current policy / status | What it protects |
|---|---|---|
| Per-trade risk | 2.00% of configured paper equity | Planned loss at the initial protective stop |
| Combined active stop risk | 4.00% | Aggregate planned stop exposure across open positions |
| Daily loss | 6.00% | Realised plus executable-side marked open-position loss for the IST session |
| Daily losing trades | 3 | Stops new entries after three losing closed trades in the IST session |
| Consecutive losing trades | 3 | Stops new entries after three consecutive losing closed trades; currently account-wide across sessions |
| Weekly warning | 5.00% | Journal warning; no automatic size reduction |
| Weekly hard halt | 8.00% | Blocks new entries for the remainder of the ISO week |
| Peak-to-trough equity drawdown breaker | IMPLEMENTED IN SOURCE · NOT RUNTIME-VERIFIED | Persistent marked-equity high-water mark; 10% default configurable limit; risk assessment and final broker transaction both block new entries while active |

**Important review gap:** Earlier risk reviews concentrated on per-trade, daily and consecutive-loss controls and did not reconcile the full portfolio-level control plan against the live entry path. Weekly protection was consequently missed in the earlier implementation review and added only after it was raised again. Treat that as a review-process defect, not as evidence that weekly protection had been implemented earlier.

**Required review discipline:** For every risk control, trace (1) the configured threshold, (2) the source data and calculation window, (3) the normal risk-assessment gate, (4) the independent final paper-broker transaction gate where applicable, (5) persistence and reset behaviour, (6) interaction with open-position guardian exits, and (7) operator-visible reason/journal event. Documentation or a helper function alone is not proof of enforcement.

The weekly and peak-drawdown circuit breakers block new entries without liquidating open positions. The guardian continues protective/trailing-stop and time-based management; the stored reference target does not trigger an exit. The consecutive-loss control currently spans sessions; do not assume it resets at the start of a new day or week. Peak drawdown is implemented in source but remains NOT RUNTIME-VERIFIED.

## Research and validation boundaries

Backtest/replay, outcome analysis, walk-forward and portfolio-stress utilities are research tools with input/data limitations. A passing software test suite, a signal count, a paper result or a release checklist does not establish profitability or production readiness. Preserve the current strategy/risk baseline while collecting evidence; parameter changes require a separately versioned and reviewed experiment.


## Historical replay is not the live paper strategy

The live scanner and paper broker continue to use the live paper settings documented above. Historical replay is a separate research pipeline with its own policy version, setup filters, score thresholds, stop model, risk governance, trailing-stop lifecycle and portfolio simulator. Do not copy historical-only values into live scanner or paper execution.

Current historical replay policy v43:
- Directional baseline score floors: STRONG_BULLISH 78; WEAK_BULLISH 82; STRONG_BEARISH 80; WEAK_BEARISH 95. The generator retains a score-70 candidate superset; baseline selection applies the directional floor. Sensitivity thresholds remain score-only 70/75/80/82.
- Historical WEAK_BULLISH candidates pass only when the completed prior-session daily NIFTY proxy is BULLISH or SIDEWAYS. BEARISH, unavailable or unrecognized daily context fails closed. Other intraday regimes are not subject to this daily gate.
- Historical initial stop: pullback extreme ±0.85×ATR14, adverse tick rounding, minimum max(ATR14, 0.60% of entry), maximum 1.50%. This differs intentionally from the live paper stop buffer/minimum.
- SHORT-only trigger range: high minus low must be <=1.35×ATR14; equality passes. LONG trigger logic is unchanged.
- Historical minimum risk utilization: **20%**, measured as final cost-inclusive stop risk after risk, margin and participation quantity caps divided by the individual trade risk budget. Below 20% rejects; exactly 20% passes; no quantity uplift is permitted.
- Historical risk: 2% per trade; maximum three daily losing trades; daily loss 6%; position-scaled aggregate active stop-risk, weekly warning/lock and peak-drawdown thresholds; at most three symbol workers and centralized portfolio simulation.

See [Historical replay correctness](HISTORICAL_REPLAY_CORRECTNESS.md) for the detailed executable flow and [Codebase implementation reference](CODEBASE_REFERENCE.md) for source ownership. The historical policy does not authorize live changes.
