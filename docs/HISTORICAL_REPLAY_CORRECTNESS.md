# Historical replay correctness audit and runbook

Last updated: 2026-12-29 (IST)
Repository branch reviewed: `main`
Code HEAD reviewed: `e3d23ca370ca09f69e01b090f8b60244b788932c`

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
- Reviewed setup boundaries include ADX15m >= 18; impulse 3–5; pullback 1–4; retracement 25–60%; trigger and prior-bar break confirmation; candle body >= 50%; long close location >= 70% / short <= 30%; VWAP distance <= 2.2 ATR; directional regime alignment; and score floors of 75 in strong regime / 82 in weak regime.
- Structural stop reconstruction uses the pullback extreme and ATR buffer, tick-aware rounding, a minimum distance of max(ATR14, 0.45% of entry), and a 1.50% maximum distance.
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

- The baseline strategy is adaptive: its required score is 75 in strong regime and 82 in weak regime.
- Score-only sensitivity is not the same strategy as the adaptive baseline. For example, a weak-regime score-78 candidate can appear in the score-75 sensitivity set while remaining ineligible for the adaptive baseline.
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
