# Paper-trading validation plan

This plan validates the local paper workflow. It does not enable broker orders, alter strategy parameters or manufacture performance evidence.

## Current operational contract

- FYERS is a read-only market-data source.
- Current-session candles come from the bucket-based WebSocket 1m -> 5m -> 15m builder. The 5m builder requires five completed 1m constituents; the 15m builder requires three committed completed 5m constituents from Candle Store. No synthetic candles.
- Startup history preload owns historical-candle REST requests. Scanner cycles read local cached history and do not issue historical-candle REST calls.
- The scanner runs every 300 seconds and produces per-symbol research decisions.
- The paper broker performs a separate serialized final validation before writing a local simulated position.
- Daily security controls: verify the current FYERS NSE-CM master has active rows for every configured equity; `tradeStatus=1`; `exSeries=EQ`; a present and clear `asmGsmVal`; valid upper/lower circuit values when published; and rejection at/outside or within 0.50% of either published band. Verify missing/stale master and missing symbol controls fail closed, and repeat the exact local-master check inside the serialized broker commit. The daily master is not an intraday surveillance feed and does not establish broker MIS margin eligibility.
- The guardian monitors strategy-managed paper positions approximately every five seconds.
- Routine guardian monitoring reads detached socket L1/L2 snapshots and does not issue FYERS REST requests. If a fresh five-level L2 book cannot absorb the entire position, the guardian must not substitute a full-size L1 fill: it records the capacity blocker and retries. A labelled L1 fallback is reserved for missing or stale L2 observations.
- Paper MIS sizing uses a simulated maximum 4× gross-notional multiplier and reserves at least 25% of notional as margin; the 98% cap applies to reserved margin. Actual FYERS leverage, stock eligibility and dynamic exchange/broker margin are not verified by this paper model. Existing positions migrate with a conservative 1× margin factor; new paper positions persist the 4× simulation factor. Risk limits remain 2% per trade, 6% daily loss, 5% weekly warning, 8% weekly hard halt, 4% combined active stop risk, two open positions, three daily losses and 2% trigger-volume participation.
- `PAPER_STARTING_CAPITAL` must be explicitly configured. Live order placement remains disabled.

## Exchange, surveillance and capital-capacity boundaries

The 4x MIS factor is only the local paper simulator's maximum buying-power assumption. It is not a representation of a broker's offer or a blanket entitlement. NSE's cash-market upfront margin floor does not cap the margin a broker or exchange may require for a specific security. GSM stages can impose 100% margin, trade-to-trade settlement, additional surveillance deposits, restricted trading frequency or no upward price movement; ASM and price-band controls can also change dynamically. The paper simulator does not currently ingest and enforce the live per-security ASM/GSM/ESM, trade-to-trade, price-band or broker MIS eligibility feeds. Therefore it must not be represented as exchange-compliant live order authorization.

Before any live adapter is considered, add and verify: (1) current FYERS order-level margin and available-funds checks for the exact symbol, side, quantity and INTRADAY product; (2) broker-side MIS eligibility and RMS limits; (3) current NSE surveillance classification, trading series, price bands/circuit limits, periodic call-auction/suspension status and any security-specific restrictions; (4) dynamic margin/ASD requirements and order quantity/price validation; and (5) exchange/broker rejection, partial-fill, cancel/modify and forced-square-off reconciliation. Missing, stale, conflicting or unavailable regulatory/broker data must block live order submission. The FYERS margin calculator is an estimate and does not itself validate product eligibility.

Capacity controls already enforced by the paper path are independent: risk-based quantity, persisted per-position margin factor, 4x maximum simulated leverage, 98% margin-utilization cap, two-position limit, 2% of current 5m volume participation and final socket top-of-book size recheck. A higher paper account balance does not bypass these caps; quantity is reduced or the candidate is rejected when any cap is reached.

## Stop, trailing-stop and target behavior

- Initial stop is based on the pullback extreme plus/minus 0.5 × ATR14, subject to the strategy's minimum and maximum stop-distance checks and instrument tick rounding.
- Guardian profit-lock levels use cost-adjusted peak R: below 1.55R no lock; 1.55–2R lock 0R; 2–2.5R lock 1.80R; 2.5–3R lock 2.15R; at/above 3R lock peak R minus 0.45R, minimum 2.15R.
- The active guardian does not apply a separate fixed-percentage hard stop. It evaluates the persisted structural/current stop and the cost-aware trailing policy; the shared helper's optional `hard_stop_pct` is not supplied by the active guardian. Stop improvements require at least max(0.25R, ₹0.15) and a three-second cooldown. Stops are not loosened.
- A reference target may be calculated from available runway and stored with the paper position. It is used for entry/runway validation only and never triggers an automatic close. The 2R requirement is minimum entry runway, not a fixed take-profit. Guardian exits are governed by protective/trailing stops, prior-session recovery and EOD square-off, subject to executable quote/depth and capacity checks.
- EOD square-off is attempted from 15:12 IST and prior-session positions are handled as recovery exits when clock health is valid.
- Every guardian exit requires a fresh, valid original L1 quote. A valid fresh L2 book is used for depth-aware execution; if L2 is missing or stale, the automatic exit reasons (`AUTO_STOP`, `EOD_SQUARE_OFF`, `RECOVERY_PRIOR_SESSION`) may use the explicitly labelled L1 paper fallback. If a fresh L2 book is present but cannot absorb the full position, the guardian blocks the exit and retries rather than pretending L1 can fill the full size. Invalid/stale L1 never produces a fill.

## Validation tracks

| Track | Required evidence |
|---|---|
| Startup and restart | Confirm the process lock is acquired; previous ephemeral history cache is cleared; positions, journal, risk state and operator settings remain; fresh preload status/errors are recorded per symbol. |
| FYERS and candle pipeline | Confirm read-only socket connection, fresh quote/depth, completed-candle timestamps, bucket-based construction and exact 5m/15m constituent requirements. Verify no synthetic candles and no scanner history REST dispatch. |
| Rolling indicators | Compare rolling outputs with batch calculations over the same completed candle set; verify EMA20, ATR14, VWAP, RVOL20 and Wilder ADX14; check warmup, correction rebuild, feed-generation changes and ERROR value clearing. |
| Scanner | Verify 300-second cadence, single-flight ownership, per-symbol diagnostics and complete all-symbol decision ledger. Confirm scanner consumes Data Feed's candle/session-volume/RVOL preparation without repeating those calculations, performs one final ranking pass and evaluates each ranked candidate once. Missing one symbol must not silently drop other symbols or the missing symbol's ledger row. |
| Paper-entry authority | Trace signal -> directional market regime and two distinct completed 15m confirmations -> final quote/depth -> session/clock/instrument -> kill switch/journal -> daily/consecutive/weekly/peak-drawdown risk, slots and duplicate checks -> persisted paper position. Confirm the broker independently checks the recorded regime/hysteresis evidence and rejected candidates record explicit reasons. |
| Weekly risk circuit breaker | Verify the ISO-week baseline is persisted, 5% warning is journaled without reducing sizing, 8% loss latches the entry halt, open-position marks include costs, restart preserves the halt, new ISO week resets it, and guardian exits remain active. |
| Guardian and exits | Verify initial stop and reference target persistence; exercise long/short executable-side protective/trailing-stop triggers, each profit-lock threshold, confirm no fixed-percentage hard stop is applied by the active guardian, tick rounding, cooldown, EOD/prior-session exits, fresh-L1 requirements, valid-L2 capacity blocking, labelled L1 fallback only for missing/stale L2 on automatic exit reasons, SQLite contention and one-position failure while other positions remain managed. Confirm crossing the stored reference target alone does not close the position. |
| Persistence and shutdown | Verify journal integrity and durable paper state; stop every worker; confirm the process lock remains held if any worker is still alive. |
| Evidence and reporting | Reconcile closed strategy-managed paper trades, costs, drawdown, R, MAE/MFE and session evidence from persisted records. Preserve zero-trade and insufficient-evidence sessions. |

## Portfolio loss-control verification checklist

Do not mark portfolio risk protection complete by checking individual constants in isolation. Verify every control end-to-end:

- [ ] Per-trade 2% risk is reflected in final paper quantity and stop-based exposure, independently of the 4× simulated MIS buying-power ceiling.
- [ ] Margin sizing uses the remaining 98% simulated margin budget, reserves at least 25% of gross notional, never exceeds 4× leverage, and is rechecked in the serialized broker transaction.
- [ ] Do not treat simulated 4× as FYERS approval: before any future live adapter, require the current FYERS order-level margin calculation, product eligibility, exchange surveillance/price-band checks and available broker funds.
- [ ] Combined active stop risk is capped at 4% across open positions.
- [ ] Daily 6% loss includes realised results and executable-side marked open-position P&L with costs; verify the final broker gate cannot bypass the daily halt.
- [ ] Three losing trades in the IST session block further entries for that session.
- [ ] Three consecutive losing trades block entries across sessions; verify its persistence and documented recovery/reset procedure.
- [ ] Weekly 5% warning is journaled without changing sizing.
- [ ] Weekly 8% halt is persisted, survives restart, blocks the final broker transaction, and expires only at the next ISO-week baseline.
- [ ] Weekly and daily calculations include open-position marks, costs, stale/missing quote fail-closed behaviour, and do not force-liquidate positions.
- [ ] Verify the persistent peak-equity high-water mark, configurable 10% default drawdown threshold, five-second guardian MTM sampling and freshness gate, open-position MTM/cost inclusion, risk-assessment block, final broker recheck, journal transitions and recovery behaviour. This source implementation is present but remains **NOT RUNTIME-VERIFIED** until authorized tests and operational evidence are collected.
- [ ] Every halt has a clear operator-visible reason and journal event; confirm how and when it can be reset.

The previous review missed weekly loss protection because it focused on per-trade/daily/consecutive controls without reconciling the complete portfolio-risk plan against executable entry gates. Future reviews must use this checklist and distinguish verified enforcement from helpers, planned controls and documentation.

## Automatic paper-entry policy

Automatic paper mode is an unattended local research experiment, not a calibrated production release. Its central authorization helper validates a fresh, valid two-sided L1 quote plus operational, data-quality, candle, session/clock, journal, kill-switch and risk gates without per-trade owner confirmation. The final serialized broker transaction independently requires a fresh socket L2 top-of-book size observation sufficient for the requested quantity for both automatic and manual paper entries. It does not authorize broker orders.

## Evidence requirements

For each candidate/trade, preserve the session date, symbol, side, strategy/config identity, signal candle timestamp, quote/depth timestamps, decision and rejection reasons, quantity, stops/targets, simulated fill assumptions, itemized costs, gross/net P&L, R, MAE/MFE, exit reason and journal identity. Never record tokens or secrets.

A complete automated test suite is useful software evidence but cannot prove live-session continuity, provider permissions, realistic fills, profitability or release approval. No CI result is claimed by this document update.

## Historical +2R-before-stop measurement

The point-in-time historical replay now measures each generated signal against
subsequent completed 5-minute candles. The simulated entry is the next bar open
with adverse entry slippage, and that execution bar is included in the outcome
path. The study classifies +2R first, initial stop first, same-bar ambiguous,
and no-touch outcomes, with symbol, 30-minute entry-time and daily-regime
breakdowns plus MFE/MAE and bars/time to event.

This is a price-path probability study only: brokerage, taxes, exit slippage,
portfolio slot/risk rejections and the guardian's trailing-stop exits are not
included in this +2R outcome rate. Same-bar target/stop touches remain
ambiguous and are excluded from the resolved win-rate denominator. A signal
that has insufficient future candles is reported as no-touch; a signal without
a next execution bar is counted as skipped. Do not interpret this metric as
net win rate, a guaranteed 2R target, or a take-profit instruction.

## 2R runway model validation

The runway gate uses the 14 completed-session ADR baseline and subtracts the
current session's full high-low range from 85% of ADR. It separately records
directional movement from the session open for diagnostics. The nearest
forward obstacle is buffered by the greater of one tick or the observed full
spread in price terms. Forward levels include the previous session, confirmed
recent daily swing pivots, the latest fully completed ISO week and current
session high/low.

An offline +2R-before-initial-stop evaluator reports target-first, stop-first,
ambiguous same-candle and untouched outcomes separately, plus MFE/MAE and
breakdowns by symbol, entry-time bucket and market regime. Same-candle touches
are not counted as wins. Historical calibration is still required before
changing the 85% ADR allowance or adding a larger volatility-based obstacle
buffer. The spread/tick buffer is an execution-aware minimum, not a claim of
statistically optimal calibration. Use completed future candles, executable
prices and transaction costs; do not infer profitability from runway pass rate.


## Layer ownership and unresolved contract checks

Use `docs/ARCHITECTURE.md` as the enduring layer ownership map. Superseded historical audit snapshots are not current architecture specifications.

Automatic paper mode is explicitly an uncalibrated research experiment. The central automatic authorization branch bypasses calibration evidence and release approval only; it still evaluates its other operational and risk gates. That helper requires a fresh, valid two-sided L1 quote. Independently, the final serialized paper broker transaction rechecks fresh socket L2 top-of-book displayed size for both automatic and manual entries. Keep the distinction between the authorization helper and final broker commit covered by regression tests.

The current guardian does not close a position merely because the stored reference target is reached. The regression contract must confirm that a position remains open after crossing that reference target unless a protective/trailing-stop, recovery or EOD exit condition independently applies.

A persistent peak-equity drawdown circuit breaker is now implemented in source with a 10% default threshold and final broker recheck. It remains NOT RUNTIME-VERIFIED until tests and operational evidence are collected.

Historical CI failures recorded in older audit notes are superseded by later successful CI evidence. Always consult the current commit's workflow run before reporting test status. A documentation update itself does not establish a new test pass. Do not weaken assertions or alter protected socket/candle construction as a cleanup shortcut.


## 2R runway and executable-price contract

A strategy signal carries the raw structural-stop and runway inputs: pullback
extremes, ATR(14), the 14-session average daily high-low range, regular-session
open, and forward obstacle levels. The independent decision validator rebuilds
the structural stop and available runway from those inputs; it does not trust
the reported `runway_r` value alone. A candidate must have at least 2.0R of
available space after the structural stop is established.

The executable order contract repeats the 2R and target-boundary checks using
the actual quote-side entry (ask for LONG, bid for SHORT). If the quote-side
entry consumes the minimum runway or moves the target beyond the nearest
forward obstacle / remaining ADR budget, paper entry is rejected. It does not
widen the initial stop or silently relax the target boundary.

The 2R value is a minimum entry-space requirement, not a fixed take-profit.
The existing cost-adjusted protective-stop ladder and uncapped upside remain
unchanged. The 10R value remains only the existing trailing-calculation cap.
