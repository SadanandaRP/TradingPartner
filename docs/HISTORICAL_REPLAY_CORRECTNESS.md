# Historical replay correctness audit and runbook

Last updated: 2026-12-31 (IST)
Repository branch reviewed: `main`
Code HEAD reviewed: `52c397c7fedfcc694f7cfdcd5bb80e248cc12067` (historical policy v43)

## Purpose and status

This document records the source-level correctness review of the historical replay pipeline and defines the evidence required for the next controlled replay. It is a historical-replay document only; it does not specify or authorize changes to the live scanner, FYERS WebSocket, socket locks, tick processing, live candle construction, paper broker, or shared live strategy path.

**Current status: SOURCE-LEVEL AUDIT RECORDED; RUNTIME CORRECTNESS NOT YET CERTIFIED.**

The latest correctness pass reviewed portfolio simulation and trade accounting, sensitivity analysis, and parallel/sequential processing. No confirmed portfolio P&L arithmetic defect was identified in the reviewed source. That finding is not proof of runtime correctness, realistic fills, profitability, or end-to-end readiness.

No code changes, tests, syntax checks, application runs, or replay runs were performed as part of that correctness pass. The user is running the next replay and will provide its outputs for reconciliation.

## Scope and non-negotiable boundaries

- Historical replay only. Keep all fixes isolated from live scanner and paper/live execution paths.
- Do not modify FYERS WebSocket/socket locks, tick processing, live 1m/5m/15m candle construction, Candle Store publication, Quote Snapshot Store, scanner, shared strategy engine, or shared execution configuration.
- Do not introduce synthetic candles or bridge missing expected sessions/bars.
- Preserve chronological processing within each symbol.
- Maximum historical replay parallelism is **3 workers**. Do not change the worker limit without explicit discussion and authorization.
- Each worker owns a complete per-symbol task. Portfolio aggregation remains centralized in the parent process.
- Preserve deterministic result ordering independently of task completion order.
- Historical replay entry acceptance must not reintroduce the removed 2R runway gate.
- The historical trailing-stop policy remains distinct from the live paper guardian. Do not copy live guardian rules into historical replay.

## Reviewed execution flow

1. **Historical data acquisition** — retrieve per-symbol daily and 5-minute data in independent chunks; record failures without fabricating missing bars. A failed recent chunk must not prevent older independent chunks from being attempted.
2. **Calendar and session validation** — verify the exchange calendar and required replay/warm-up years. Missing, stale, or unverifiable calendar coverage must fail closed. Special sessions require verified schedules.
3. **Candle integrity and continuity** — validate timestamps, session membership, OHLCV, duplicates, expected coverage, and continuity. Keep valid observed rows but mark incomplete coverage; do not synthesize missing bars.
4. **Indicator preparation** — calculate indicators from chronologically available completed candles. Warm-up history may precede the evaluation window; portfolio evaluation remains restricted to the requested evaluation window.
5. **Market context** — build point-in-time index, volatility, breadth, and completed 15-minute regime context. Regime confirmation requires distinct completed 15-minute observations and resets across gaps or regime changes.
6. **Per-symbol candidate generation** — evaluate each symbol chronologically, apply the historical setup filters, and independently validate the candidate structure and score.
7. **Parallel scheduling** — run at most three whole-symbol tasks concurrently. Merge results in original universe order, not completion order. The parent applies deterministic candidate ranking.
8. **Central portfolio simulation** — process the combined candidate set against shared capital, open-position, risk, margin, participation, daily-loss, and per-symbol daily-trade constraints.
9. **Trade lifecycle and accounting** — manage entry, stop changes, exits, costs, realised R, equity marks, and unresolved positions in one portfolio ledger.
10. **Sensitivity and research diagnostics** — reuse the candidate superset where configured, but run a separate portfolio simulation for each score threshold. Keep score-only sensitivity distinct from the adaptive baseline.

## Source-level findings recorded

### Indicators and filters

The source review recorded these intended historical calculations and decision boundaries:

- 5-minute EMA20 uses an initial 20-close SMA seed followed by the EMA recurrence.
- 5-minute ATR14 uses true range and Wilder smoothing.
- 5-minute VWAP resets by IST session and uses typical price weighted by volume.
- 5-minute RVOL20 uses current completed-bar volume against the preceding 20-bar average.
- 15-minute ADX14 uses Wilder directional movement, true range, and DX smoothing.
- The time-of-day RVOL path compares current-session cumulative volume through the decision time with matching-time cumulative volume from the prior 20 eligible regular sessions. Missing, duplicate, or discontinuous required history makes the value unavailable rather than silently substituting a different measure.
- Reviewed setup boundaries include ADX15m >= 18; impulse 3–5; pullback 1–4; retracement 25–60%; trigger and prior-bar break confirmation; candle body >= 50%; long close location >= 70% / short <= 30%; VWAP distance <= 2.2 ATR; required VWAP side and 3-bar VWAP slope; directional regime alignment; SHORT-only full trigger range <= 1.35 ATR; and regime-specific score floors STRONG_BULLISH 78, WEAK_BULLISH 82, STRONG_BEARISH 80 and WEAK_BEARISH 95. The candidate generator floor is 70 and is not the adaptive baseline floor.
- Structural stop reconstruction uses the pullback extreme plus/minus 0.85×ATR14, adverse tick-aware rounding, a minimum distance of max(ATR14, 0.60% of entry), and a 1.50% maximum distance.
- The historical entry path does not apply the removed 2R runway acceptance gate. Do not confuse this with separate live/paper execution contracts.

These are source-review observations, not fresh numerical parity results from the upcoming replay.

### Portfolio simulation and accounting

The reviewed source path:

- validates the signal and trigger candle and requires the next 5-minute execution candle;
- groups candidates by execution timestamp and applies deterministic ranking;
- checks shared account and portfolio constraints before accepting an entry;
- calculates adverse entry fill, tick alignment, stop distance, risk-based quantity, margin and participation limits;
- checks aggregate active stop risk before opening a position;
- records entry evidence and manages positions centrally;
- includes gross P&L, itemised estimated costs, net P&L, realised R and cost-inclusive R in the trade accounting path; and
- contains a per-trade reconciliation calculation for gross, costs, and net results.

No confirmed arithmetic defect was found in the reviewed sections. The following limitations remain important:

- Entry decisions for a timestamp are processed before that execution candle's high/low is processed for exits. A position that exits later within the same candle does not free a slot for another entry at that candle's open.
- Drawdown is based on completed 5-minute closing marks; it is not a measurement of the maximum intrabar equity drawdown.
- OHLC candles cannot establish actual executable fills, spread, queue priority, market impact, or intrabar event ordering.
- Missing exit evidence may leave a position explicitly unresolved; unresolved positions must not be silently counted as ordinary closed trades.

### Historical trailing-stop lifecycle

The reviewed historical policy is:

1. Start with the original structural stop.
2. After a completed 5-minute close reaches net +0.85R, move to cost-aware breakeven.
3. Activate the ATR trail only after lifetime favourable peak reaches net +1.5R.
4. Use Wilder ATR14 and the multiplier fixed at entry from entry-time ADX: strong 2.5, moderate 2.0, weak 1.5.
5. Ratchet protectively only; never loosen the stop.
6. Make a newly calculated stop effective from the next 5-minute candle.
7. Do not add a fixed take-profit or unrelated exit rule.

The next validation must explicitly inspect same-candle BE/ATR transitions, entry-candle stop exposure, gap-through stops, and stop-hit ordering. Source ordering alone is not runtime proof.

### Sensitivity analysis

The reviewed sensitivity path generates one candidate superset at the configured minimum score floor (70), then filters that set for score-only thresholds 70, 75, 80, and 82. Each threshold receives an independent portfolio simulation.

Important interpretation:

- The baseline strategy is adaptive and directional: STRONG_BULLISH 78, WEAK_BULLISH 82, STRONG_BEARISH 80 and WEAK_BEARISH 95.
- Score-only sensitivity is not the same strategy as the adaptive baseline. A candidate can appear in a lower score-only sensitivity set while remaining ineligible for its directional baseline regime floor.
- Candidate count is not executed-trade count. A sensitivity `signals` field must not be presented as trades.
- Average net R must be interpreted with the number of trades contributing a valid realised-R value; missing-R coverage should be reported.

No independent threshold-by-threshold regeneration parity run has yet been recorded for the optimized candidate-superset path.

### Parallel and sequential processing

The reviewed scheduler:

- caps the pool at three workers;
- submits whole-symbol tasks and preserves chronological work within each symbol;
- collects completed tasks without relying on completion order;
- merges results in original universe order;
- performs portfolio simulation centrally after candidate aggregation; and
- on a worker-pool failure, discards partial worker results and reruns the symbol tasks sequentially.

This structure is consistent with deterministic aggregation at source level. **Parallel/sequential runtime parity is not yet proven.** The fallback path may reset progress counters, so progress can move backwards even when the final result is correct. This is a reporting issue to verify separately from trade correctness.


## Current active historical replay policy — 2026-12-31

This section supersedes older threshold descriptions elsewhere in this document. Source of truth is services/historical_replay_policy.py at code HEAD 52c397c7fedfcc694f7cfdcd5bb80e248cc12067, policy version historical-replay-minimum-risk-utilization-20pct-policy-v43. The implementation is historical-replay-only unless explicitly labelled as a shared sizing input.

### Exact strategy and signal policy

| Area | Current historical replay rule |
|---|---|
| Candidate-generation floor | 70/100, intentionally generates a shared candidate superset |
| Baseline regime floors | STRONG_BULLISH 78; WEAK_BULLISH 82; STRONG_BEARISH 80; WEAK_BEARISH 95 |
| Score-only sensitivity | 70, 75, 80, 82; separate from the adaptive directional baseline |
| Impulse | 3, 4 or 5 consecutive 5m bars |
| Pullback | 1, 2, 3 or 4 bars immediately after impulse |
| Pullback retracement | 25%–60% of impulse range |
| 15m trend strength | Wilder ADX14 >= 18 |
| Trigger body | >= 50% of trigger range |
| Trigger close location | LONG >= 70%; SHORT <= 30% |
| Trigger break | LONG close above prior bar high; SHORT close below prior bar low |
| VWAP | Must be available; trigger must be on the correct side and slope in the trade direction; slope lookback is 3 bars |
| VWAP distance | Absolute trigger-close distance <= 2.20×ATR14 |
| SHORT-only range guard | Trigger high-low <= 1.35×ATR14; equality passes; LONG is unaffected |
| Historical score weights | ADX momentum 25; directional relative strength 25; time-of-day RVOL 20; golden retracement 15; candle conviction/spread 15 |
| Unknown historical spread | No archived bid/ask; spread is unknown and receives neutral score 50 rather than a fabricated spread |
| 5m indicator warm-up | 40 bars; same-session warm-up 5 bars |
| 15m context warm-up | 30 completed bars |
| Time-of-day RVOL | Matching-time cumulative-volume comparison against 20 prior eligible regular sessions |
| Entry window | 09:45–14:45 IST |
| Counterfactual window | 09:45–11:30 IST; not the baseline |
| EOD cutoff | 15:12 IST |

The market regime is reconstructed at each completed 5m close from completed NIFTY 5m/15m candles, completed India VIX 5m candles and OHLC-derived breadth. Breadth compares each stock's completed 5m close with its last completed prior-session daily close; unchanged symbols remain in the denominator. This is a proxy, not archived live quote breadth. Regime confirmation requires two distinct completed 15m observations. LONG candidates must align with bullish regimes and SHORT candidates with bearish regimes; this is intentional policy.

### Daily regime proxy gate

Only WEAK_BULLISH intraday candidates receive the additional daily NIFTY proxy gate:
- The proxy requires 21 completed daily rows and compares the latest completed close with the close 20 session intervals earlier.
- Change >= +1.5% is BULLISH_DAILY_PROXY.
- Change <= -1.5% is BEARISH_DAILY_PROXY.
- Between those boundaries is SIDEWAYS_DAILY_PROXY.
- Only BULLISH_DAILY_PROXY and SIDEWAYS_DAILY_PROXY pass WEAK_BULLISH.
- BEARISH, insufficient, missing or unrecognized proxy states fail closed.
- The daily rows are filtered to sessions strictly before the replay session; same-session daily close is not used.
- Other intraday regimes are not subject to this extra daily gate.
- Gate diagnostics count checked WEAK_BULLISH evaluation bars and allowed/rejected daily states. Signal evidence records the daily proxy and gate disposition.

### Structural stop and entry eligibility

Historical initial stop is constructed from the pullback extreme:
- LONG raw stop = pullback low − 0.85×ATR14.
- SHORT raw stop = pullback high + 0.85×ATR14.
- LONG stops are rounded adversely down; SHORT stops adversely up to instrument tick.
- Minimum stop distance = max(ATR14, 0.60% of entry).
- Maximum stop distance = 1.50% of entry.
- If minimum exceeds maximum, or the resulting stop is invalid/outside maximum, reject the setup.
- Historical replay intentionally does not apply the removed 2R runway acceptance gate. This must not be confused with the live paper entry contract, which retains its own runway requirement.

### Risk, capacity and utilization policy

| Control | Current historical replay policy |
|---|---|
| Per-trade risk budget | 2.00% of current marked portfolio equity |
| Minimum risk utilization | 20.00% of that individual trade's risk budget |
| Utilization numerator | Final cost-inclusive planned stop risk, including modeled adverse stop fill |
| Utilization denominator | Individual trade risk budget (2.00% of current marked equity) |
| Quantity stage | Calculated after risk sizing and constrained by margin and participation caps before utilization is measured |
| Floor behavior | Reject only when utilization < 20%; exactly 20% passes; never increase quantity to satisfy the floor |
| Daily loss limit | 6.00%; daily loss control is applied from replay start with zero prior daily-loss count assumption |
| Maximum daily losing trades | 3 |
| Consecutive-loss halt | 3 within an NSE session; replay starts with zero prior session streak; overall replay streak is reported separately |
| MIS leverage model | 4.00× simulated ceiling |
| Cash/margin utilization cap | 98.00% of margin budget; not 98% of gross notional |
| Minimum margin reserve | 25% of gross notional, implied by 4× leverage |
| Participation cap | 2.00% of the relevant 5m volume |
| Aggregate active stop-risk cap | 2.00% × effective replay position count |
| Weekly warning | 5.00% × effective positions / 2 |
| Weekly loss lock | 8.00% × effective positions / 2 |
| Peak drawdown entry halt | 10.00% × effective positions / 2 |

The position count is read from PAPER_MAX_OPEN_POSITIONS through services.paper_risk_config.MAX_OPEN_POSITIONS; default is 2 and the parser accepts any positive whole number. If simulate_trades(max_slots=...) applies a smaller effective slot count, position-dependent historical thresholds use that effective count. This scaling is historical replay policy; live paper's 4% combined active stop-risk, weekly and daily controls are not silently scaled by this historical helper.

For a two-slot baseline, limits are 4% aggregate active stop risk, 5% weekly warning, 8% weekly lock and 10% peak drawdown halt. At one slot they are 2%, 2.5%, 4% and 5%; at three slots they are 6%, 7.5%, 12% and 15%. Per-trade risk remains 2%, daily loss remains 6%, and max daily losing trades remains 3 at every slot count.

### Historical cost and fill assumptions

- Default adverse slippage is ₹0.05 per share per executed side, configurable through HISTORICAL_SLIPPAGE_PER_SHARE; value must be finite and non-negative.
- The policy's fixed-cost parameter defaults to ₹0 in the price-only diagnostic; the portfolio simulator uses the shared itemized trading-cost calculation and its configured fixed/slippage assumptions.
- Historical bid/ask, L2 depth, quote freshness and actual executable liquidity are unavailable. They are not reconstructed or fabricated.
- Entry and stop fills are tick-aware and adverse. Stop exits account for gaps through the stop and modeled slippage.
- The simulator applies entries for a timestamp before processing that execution candle's high/low exits. Same-bar exit does not free an entry slot at that same bar's open.
- Drawdown is sampled at completed 5m closes; intrabar maximum equity drawdown is not reconstructed.
- Unresolved positions and missing exit evidence remain separately identified; they are not silently counted as normal closed trades.

### Historical trailing-stop lifecycle

1. Original structural stop is active at entry.
2. A completed 5m close at net +0.85R can move the stop to cost-aware breakeven.
3. ATR trail activation requires lifetime favourable peak net +1.50R.
4. ATR14 is Wilder-smoothed; multiplier is fixed at entry using entry-time ADX: weak ADX <=20 uses 1.50; strong ADX >=25 uses 2.50; otherwise 2.00.
5. Stop changes are protective only and become effective from the next 5m bar.
6. Minimum ratchet improvement is max(0.25R, ₹0.15).
7. There is no fixed take-profit/target exit in the historical simulator.

### Replay acquisition, scheduling and analytics

- Period choices: 1M, 3M, 6M, 1Y. The evaluation window ends at the last completed NSE session.
- Daily and intraday indicator warm-up starts 60 calendar days before the evaluation window. Provider request chunks are capped at 364 calendar days for daily and 98 for intraday requests.
- Daily context requires 21 prior completed NSE sessions. Time-of-day RVOL uses 20 eligible prior regular sessions. Exchange holiday and special-session calendar coverage must be verified for all input years.
- Missing, duplicate, invalid or unexpected bars are not synthetically filled. Gaps reset indicator prefixes and remain coverage failures.
- Candidate generation is per-symbol chronological. At most three worker processes run; largest workloads are submitted first, in-flight work is bounded, and final results are merged deterministically. Worker-pool failure discards partial results and retries sequentially. Portfolio simulation/accounting is centralized in the parent.
- Historical trade charts include up to two hours after exit, capped at the applicable NSE session close. The chart does not cross into the next session or synthesize bars; post-exit observations are descriptive only and do not change trade P&L or playback exit.
- Outcome analytics include bootstrap confidence intervals (1,000 samples, seed 1729), 2.5% tail VaR, time buckets, and risk-adjusted metrics only when at least 30 daily observations are available. Walk-forward uses 3 folds (minimum 2, maximum 5), at least 30 trades per fold, at least 30 holdout trades, 20% holdout and 5-trade embargo. These are research diagnostics, not proof of profitability.

### Verification status at this documentation update

The code HEAD is 52c397c7fedfcc694f7cfdcd5bb80e248cc12067. The 20% floor was source-verified in the policy constant, policy snapshot and simulator import/enforcement path. The current documentation update did not run tests, syntax checks, the application or a historical replay. The previously recorded CI #4511 evidence belongs to code HEAD 456a0240f7ba33cf4c0d0d9eab51daa2d9c19d8a, not this later HEAD. Historical replay runtime, numerical parity, fill realism and profitability remain uncertified.

## Required evidence from the next replay

Keep the strategy parameters, replay dates, symbol universe, starting capital, cost assumptions, calendar inputs, and other replay settings identical to the comparison baseline. Record the exact configuration rather than relying on screenshots or memory.

Preserve the following outputs:

| Evidence | Required fields |
|---|---|
| Run identity | Run ID, code commit, start/end dates, timezone, starting capital, configuration and cost assumptions |
| Universe and data | Requested symbols, eligible/excluded symbols, exclusion reasons, per-symbol coverage, missing chunks, calendar provenance |
| Candidate ledger | Symbol, signal/trigger timestamp, side, score, regime, adaptive required score, indicator inputs, validation result and rejection reason |
| Portfolio ledger | Entry/exit timestamps and prices, quantity, original/current stop, stop-change timestamps, exit reason, costs, gross/net P&L, realised R and unresolved status |
| Equity and risk | Capital progression, open positions, margin use, active stop risk, daily/weekly controls, drawdown marks and unresolved exposure |
| Sensitivity | Threshold, candidate count, executed trade count, valid realised-R count, net P&L, average net R and drawdown |
| Parallel execution | Worker count, task list/order, per-symbol completion/errors, fallback status, sequential/parallel mode and candidate/diagnostic totals |
| Diagnostics | Rejection counts by stage, missing-data reasons, accounting reconciliation differences and any warning/error logs |

Do not change filters or risk parameters to make the run produce more trades. A zero-trade run is valid evidence if the recorded gates and data explain it.

## Reconciliation and acceptance checklist

- [ ] Confirm the run used the intended code commit and exact configuration.
- [ ] Confirm the eligible/excluded symbol population and data coverage before interpreting strategy outcomes.
- [ ] Verify every accepted candidate appears once in the parent candidate ledger and has a traceable decision timestamp.
- [ ] Verify every executed entry maps to an eligible candidate and the next-bar execution convention.
- [ ] Verify every closed trade reconciles gross P&L, itemised costs, net P&L, and realised R against the original 1R exposure.
- [ ] Verify open, end-of-replay, and unresolved positions are reported separately from closed trades.
- [ ] Inspect same-bar stop hits, gap-through stops, entry-bar stop exposure, simultaneous exits, and BE/ATR stop transitions.
- [ ] Verify daily symbol trade limits persist after a position closes.
- [ ] Compare each sensitivity threshold's candidates and results; distinguish candidates from fills and report realised-R sample coverage.
- [ ] Compare the optimized sensitivity superset against an independent threshold-specific candidate-generation reference before declaring semantic parity.
- [ ] Compare three-worker and sequential runs at per-symbol candidate, diagnostic, ordering, portfolio-ledger, and final-accounting levels.
- [ ] Confirm a worker failure does not mix partial worker output with sequential fallback output.
- [ ] Record the progress-reset behaviour if fallback occurs; do not treat progress UI as the authoritative completion ledger.
- [ ] Preserve the exact artifacts and logs used for reconciliation.

Runtime parity acceptance requires the same inputs and configuration to produce equivalent per-symbol candidate sets, ordering, diagnostics, portfolio decisions, trade ledger, and accounting within explicitly defined numeric tolerances. A matching final P&L alone is insufficient.

## Explicitly not certified

Until the required replay evidence and authorized verification are reviewed, do not claim:

- complete historical replay correctness;
- parallel/sequential equivalence;
- sensitivity optimization equivalence to independent threshold runs;
- intrabar maximum drawdown accuracy;
- real-world fill accuracy or broker reconciliation;
- profitability, robustness, or production readiness.

This document records the review and run requirements. It does not authorize changes outside historical replay, and it does not itself constitute a test or replay result.
