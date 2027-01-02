# Historical replay correctness audit and runbook

Last updated: 2027-01-02 (IST)
Repository branch reviewed: `main`
Pre-alignment `main` HEAD: `e7bece5cf709eb7ee23ac4107255b395235f52f3` (historical replay policy v58)

## Purpose and status

This document records the source-level correctness review of the historical replay pipeline and defines the evidence required for the next controlled replay. It is a historical-replay document only; it does not specify or authorize changes to the live scanner, FYERS WebSocket, socket locks, tick processing, live candle construction, paper broker, or shared live strategy path.

**Current status: SOURCE-LEVEL AUDIT RECORDED; RUNTIME CORRECTNESS NOT YET CERTIFIED.**

The latest correctness pass reviewed portfolio simulation and trade accounting, sensitivity analysis, and parallel/sequential processing. No confirmed portfolio P&L arithmetic defect was identified in the reviewed source. That finding is not proof of runtime correctness, realistic fills, profitability, or end-to-end readiness.

The earlier correctness pass was source-only. The six-stage v58 filter replacement is a source implementation; no tests, syntax checks, application runs, or replay runs have been performed for this change. Runtime correctness remains uncertified.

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
10. **Final reporting and robustness checks** — publish baseline portfolio results, trade accounting, outcome-quality checks, and chronological validation when history coverage and sample requirements permit.

## Source-level findings recorded

### Final six-stage historical replay filter policy — v58

The replay filter engine evaluates only the six stages below. It reads validated completed 5m/15m candles and prepared point-in-time market evidence. It does not call REST APIs, read live WebSocket state, acquire socket locks, construct candles, or mutate Candle Store.

**Candle and indicator inputs**

- Historical replay loads completed 5m equity candles and completed 5m NIFTY/India VIX candles. Daily stock and NIFTY history is retained for prior-close breadth, relative strength, ADR and turnover ranking.
- Replay warm-up matches the authenticated feed preload for indicator-seeded series: daily 35 request-days / 70 calendar days; equities 23 request-days / 46 calendar days; NIFTY 23 request-days / 46 calendar days. India VIX is a point-in-time value aligned to each NIFTY 5m evaluation timestamp, so its replay request starts at the selected evaluation start and has no pre-evaluation indicator warm-up. All fetched series stop at the selected replay's evaluation end date; later candles are not loaded into the replay.
- Historical 15m candles are derived only from exact contiguous triples of completed 5m candles through the same `aggregate_15m` helper used by the history preloader. No separate 1m or 15m REST history is loaded. Live socket construction remains untouched.
- Live 5m construction uses five completed 1m candles; live 15m construction uses three committed completed 5m candles. Missing intervals remain unresolved; synthetic bars are prohibited.
- Existing rolling-indicator outputs are 5m EMA20, ATR14, session VWAP and RVOL20, plus 15m ADX14. Replay may derive additional calculations such as 5m ADX14 and 15m EMA50 from the point-in-time completed candle prefix.
- The existing rolling-indicator worker requires 84 completed 5m and 28 completed 15m historical seed bars with continuity and publication readiness. The shared market-regime classifier separately requires at least 60 completed 5m and 30 completed 15m bars, plus its own warm-up evidence. The historical replay policy waits for 84 completed 5m bars and 30 completed 15m context bars before candidate evaluation. These are separate requirements; none guarantees that every instrument's preload will satisfy them.

**Stage 1 — NIFTY market regime**

- Require completed NIFTY 5m/15m history and valid India VIX and breadth evidence.
- 15m ADX14 ≥18 for directional regimes; ≥22 for strong regimes.
- LONG requires NIFTY above session open, rising 15m EMA20 and +DI > −DI. SHORT requires the inverse.
- Strong bullish breadth ≥53%; weak bullish breadth ≥50% and <53%; strong bearish breadth ≤47%; weak bearish breadth >47% and <50%, subject to corresponding ADX conditions.
- Breadth requires at least 20 observations and 80% coverage.
- ATR percentile ≥92 or India VIX ≥25 blocks as HIGH_VOLATILITY. India VIX ≥20 blocks new entries.
- Require current-session 5m/15m continuity and two distinct consecutive completed 15m regime confirmations. Missing intervals remain missing; SIDEWAYS, HIGH_VOLATILITY, ABNORMAL_MARKET or unavailable required evidence blocks entries.
- Historical breadth is an OHLC proxy from completed equity 5m closes versus prior completed daily closes; it is not archived historical live-quote breadth.

**Stage 2 — NIFTY market quality**

- 5m ADX14 ≥20.
- 5m ATR14 ≥max(12 NIFTY points, 0.85×SMA50(ATR14)).
- 5m close must be on the regime-correct VWAP side; no more than three VWAP crossings since 09:45.
- 15m EMA20/EMA50 alignment; NIFTY close on the correct side of 15m EMA20; directionally aligned 15m EMA20 slope.
- DI dominance ≥5%; reject three consecutive declines in completed 15m NIFTY ADX.
- ER10 is not an entry filter.

**Stage 3 — Individual stock quality**

- 5m RVOL20 ≥1.25 and 5m ADX14 ≥22.
- Directional breakout of the 09:15–09:30 opening range.
- No more than three close-side VWAP crossings since 09:30.
- 5m EMA20 slope directionally aligned over three completed bars.
- LONG close and pullback remain above session VWAP; SHORT close and pullback remain below session VWAP.
- Failure is isolated to the affected symbol/evaluation. There is no rest-of-session stock latch.
- Daily NATR14 and ER10 are not filters.

**Stage 4 — Impulse and pullback setup**

- Impulse: 3–5 contiguous completed 5m candles. Pullback: 1–4 candles.
- Latest and previous completed stock 15m ADX14 ≥25.
- LONG retracement 37–50%; SHORT retracement 23–50%.
- LONG structure: higher highs and higher lows. SHORT structure: lower highs and lower lows.
- At least two directional impulse candles; counter-body ratio ≤0.50.
- Impulse close location: LONG ≥60%, SHORT ≤40%; directional structure transitions ≥50%.
- Final pullback rejection: LONG must be bullish, close in the upper half (close location ≥50%) and have a lower wick ≥0.50×body. SHORT must be bearish, close in the lower half (close location ≤50%) and have an upper wick ≥0.50×body.

**Stage 5 — Trigger confirmation**

- LONG trigger closes above the previous completed 5m high; SHORT closes below the previous completed 5m low.
- Trigger body ≥65%; close location LONG ≥70%, SHORT ≤30%.
- Maximum trigger range ≤1.35×ATR14.
- Trigger close is within 2.20×ATR14 of session VWAP, on the correct VWAP side, with a directionally aligned 3-bar VWAP slope.
- There is no minimum trigger-range filter.

**Stage 6 — Score, stop and entry risk**

- Strong-regime score ≥75; weak-regime score ≥82. The weighted score uses ADX momentum (25%), directional relative strength (25%), time-of-day RVOL (20%), retracement quality (15%) and candle conviction/spread (15%).
- Structural stop: LONG pullback low −0.85×ATR14; SHORT pullback high +0.85×ATR14.
- Minimum stop distance =max(1.00×ATR14, 0.30% of entry); maximum stop distance =1.50% of entry.
- Validate instrument tick size, entry/exit costs and slippage.
- Open-position capacity and aggregate active stop risk are configuration-driven. Historical replay applies its 98% cash-utilization cap and 4.00× MIS leverage ceiling. There is no additional fixed time-of-day entry window; the EOD cutoff is for position exits, not signal eligibility.
- No minimum risk-utilization floor remains. The removed 2R runway entry rejection remains removed.

Daily OHLCV may still support the historical breadth proxy, relative-strength scoring and liquidity/ADR ranking. That does not make daily NATR14 or a daily directional-regime gate part of the entry policy. Simulator risk controls, trading costs and exit management remain downstream of signal filtering and are not additional signal filters.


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


## Current active historical replay policy — 2027-01-02

The active historical signal policy is the six-stage candle-derived policy v58 described above. Historical acquisition and candle/indicator preparation precede replay evaluation. Daily/5m history windows match the feed preload, 15m rows are derived from exact completed 5m triples, and all retrieval ends at the selected evaluation cutoff. Validated cache entries are reused only when their completeness validator passes; cache misses use quota-limited REST, and incomplete 5m chunks are not cached. No filter initiates REST calls or touches protected live transport or candle-construction code.

The 2027-01-02 feed-alignment correction aligns NIFTY 5m warm-up with the actual 23-request-day / 46-calendar-day preload and limits India VIX history to the selected evaluation window.

The subsequent coverage correction separates **symbols with observed 5m rows** from **5m replay-eligible symbols**. A symbol is counted as 5m replay-eligible only when both its evaluation window and its pre-evaluation indicator/RVOL warm-up are complete and no 5m loader/integrity failure is recorded. The worker still retains unambiguous observed bars for partial point-in-time replay; this diagnostic correction does not silently discard valid segments or change candidate filters. A separate full-data-eligibility count additionally requires complete daily history and prior daily warm-up readiness.

Shared NIFTY daily, NIFTY 5m and VIX 5m readiness now use consistent `COMPLETE`, `PARTIAL`, `INVALID` and `UNAVAILABLE` statuses. Invalid/rejected data is not mislabeled as merely unavailable. VIX's zero pre-evaluation warm-up remains intentional because it is consumed by exact timestamp and does not seed rolling indicators.

Cold-cache loading remains deliberately quota-paced and sequential at the symbol level. No additional REST concurrency was introduced: improving throughput requires measured timings and quota telemetry before changing that safety trade-off. Coverage checks remain explicit and strict; no validation gate was removed.

No tests, syntax checks, application runs or replay runs were performed for these updates; runtime correctness and measured performance remain uncertified.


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
