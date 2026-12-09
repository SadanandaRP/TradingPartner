# Paper-trading validation plan

This plan supplements automated tests. It does not enable live broker orders,
change strategy parameters, or manufacture paper-trading performance.

## Automated execution

Run on Python 3.11 in a clean environment:

```powershell
python -m pip install -r requirements.txt
python -m pytest -q
```

CI already runs the complete pytest suite on pushes and pull requests to
`main`. A green test suite proves only the covered software contracts; it does
not prove a profitable strategy or successful live-market operation.

## Acceptance tracks

| Track | Automated coverage | Additional acceptance evidence |
|---|---|---|
| 1. Full suite | Entire existing pytest suite plus this file | Attach unedited CI run URL, commit SHA, pass/fail/skip counts; fix every failure before proceeding. |
| 2. FYERS → scanner → signal → risk → paper entry | Scanner blocked/no-signal cases, paper broker final-snapshot requirement, broker safety tests | In a controlled test session, record one complete trace from FYERS candles/quotes/depth through scanner proposal, risk decision, authority gates and persisted paper entry. Confirm journal events and no broker order API call. |
| 3. Stops/profit lock/monitoring | Stop rounding and net peak-R calculations | Exercise long and short positions with rising/falling marks, stop hit, target hit, trailing-stop raise, missing depth, stale quote, clock invalid, end-of-day and prior-session recovery. Verify persisted stop and close events. |
| 4. Data failures/recovery | Disconnected FYERS, provider timeout, stale/future quote rejection | Simulate token expiry, malformed/partial quote response, missing symbol, rate limit, depth failure and reconnection. Confirm entries stay blocked until fresh quote + verified depth return. |
| 5. Fills and costs | Directional bid/ask fill logic and cost-sensitive peak-R calculation | Reconcile each simulated fill against executable side of quote, quantity/depth, tick size, spread, slippage and current statutory charges. Do not treat configured cost estimates as verified exchange charges. |
| 6. Paper results | Net-P&L accounting and exclusion of TEST/DEMO rows | Persist every signal, rejection, fill, modification and exit. Produce daily/monthly reports from closed strategy-managed trades only, with costs and drawdown. |

## Automatic local paper-entry policy

TradingPartner is designed to run its local paper workflow unattended. No
per-trade owner approval, manual entry confirmation, signed calibration
approval, or independent paper-release approval is required to create a
local paper position in the explicitly enabled automatic paper-experiment
mode.

Automatic mode is a personal-use research experiment, not a calibrated
production release and not evidence of profitability. It does not authorize
broker orders. FYERS remains read-only and
`LIVE_ORDER_PLACEMENT_ENABLED=false` must remain enforced.

The automatic path may bypass only the calibration-registry and independent
paper-release approval requirements. It must not bypass objective operational
or risk controls. Every proposed entry must still pass all of the following
at the final decision point:

- Authenticated FYERS quote for the exact canonical instrument; no demo or
  fallback prices.
- Fresh, internally consistent quote with valid spread and positive volume.
- Verified FYERS bid/ask depth and sufficient executable quantity.
- Valid instrument identity and complete required candles.
- Verified NSE trading calendar, session and entry cutoff.
- Valid clock synchronization and intact hash-chained journal.
- Clear kill switch and no freeze/recovery condition.
- Phase-1 risk limits, available portfolio slots, daily loss/exposure limits,
  valid stop/quantity calculations and all strategy-specific entry rules.
- No duplicate position, duplicate signal execution or concurrent scan
  ownership conflict.

If any required operational, data-quality, market, portfolio-risk or integrity
gate fails, the candidate is rejected and the reason is journaled. The system
must not ask the owner to approve it or silently weaken the failed gate.
It should resume automatically only after the relevant condition is healthy.

The authority response must label this path
`AUTOMATIC_PAPER_EXPERIMENT` / `AUTOMATIC_PAPER_NOT_CALIBRATED` so that
experimental paper activity is never represented as independently approved,
calibrated or production-ready. Manual entry paths, if retained, must not be
used by the automatic scanner and must not change the automatic policy.

Calibration evidence, the 1,600-session FHS validation, independent review,
and signed release packages remain required for any future production
readiness claim. They are evidence milestones, not per-trade approvals and
not prerequisites for the local automatic paper experiment.

## Required paper-trading record

For every candidate/trade, retain:
- session date, symbol, side, strategy version and configuration hash;
- signal candle timestamp, score and module scores;
- quote/depth timestamps, bid, ask, LTP, spread and available quantities;
- risk decision, rejection reasons, approved quantity and stop/target;
- simulated entry/exit prices, fill assumptions and slippage;
- brokerage, exchange charges, STT, GST, stamp duty and other applicable costs;
- gross P&L, net P&L, R multiple, MAE/MFE and exit reason;
- journal sequence/hash and software commit SHA.

Never put FYERS access tokens, app secrets, or other credentials in test fixtures,
logs, reports, screenshots, or Git.

## Exit criteria before unattended paper operation

- Complete pytest suite passes with no unexplained skips or xfails.
- End-to-end paper-entry trace succeeds using FYERS read-only data and verified
  depth; all invalid/stale/missing data cases block entries.
- Stop/target/profit-lock/guardian tests pass for long and short positions.
- Restart/recovery and journal-integrity checks pass.
- Fill and cost assumptions are documented and reconciled to current charges.
- Paper operation has a sufficiently populated, auditable sample across market
  regimes. Set sample-size and duration criteria before reviewing outcomes.
- Live order placement remains disabled.

## Important boundary

A passing test suite is not a profitability result. Paper results are not live
execution results. Do not tune strategy settings until the baseline evidence is
collected and reviewed.


## One-command paper-readiness automation

Run locally from the repository root with the virtual environment activated:

```powershell
python scripts/paper_readiness.py
```

The runner validates the local paper-only configuration and required validation
components, executes the complete pytest suite, and writes:
- `artifacts/paper_readiness_report.md`
- `artifacts/paper_readiness_report.json`
- `artifacts/pytest-junit.xml`

GitHub Actions runs the same automation on pushes and pull requests to
`main`, on manual dispatch, and on weekday schedule. Reports are uploaded as
workflow artifacts for 30 days.

This automation is intentionally offline-safe: it does not authenticate with
FYERS, call market-data endpoints, create paper trades, place broker orders,
or change strategy configuration. It cannot automatically prove real-session
market-data continuity, full-session stability, broker-side permissions,
exchange fill quality, or profitability. Those require a supervised read-only
market session and auditable paper-trading records. A PASS is not release
approval and never authorizes live trading.

## Automatic daily session evidence

While the local application is running, each completed five-minute scanner
cycle is aggregated into a date-scoped SQLite evidence record. The record
tracks total cycles, valid/degraded feed cycles, missed scan intervals,
signals, opened/rejected paper entries, and latest feed coverage. After 15:35
IST on a verified NSE trading day, the scanner worker finalizes that day's
record exactly once and appends a hash-chained
`PAPER_SESSION_EVIDENCE_FINALIZED` journal event.

The current record is exposed through the existing read-only
`GET /api/strategy/scan/research/status` endpoint as
`paper_session_evidence`. No FYERS credentials or raw authentication
responses are included. If the application was offline or collected no cycles,
the record is finalized as `INSUFFICIENT_SESSION_EVIDENCE`, never as a pass.
Collected evidence is marked `COLLECTED_REQUIRES_REVIEW`; it does not grant
entry authority or satisfy the independent signed paper-release gate.

The runtime evidence collector depends on the local TradingPartner process
remaining available during the NSE session. It does not run from GitHub Actions
and cannot reconstruct a session the local application missed.
