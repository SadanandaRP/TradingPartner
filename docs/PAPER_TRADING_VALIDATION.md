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

## Current entry-authorization boundary

The central entry authority checks the signed calibration evidence registry
on every final authorization attempt. Evidence registration requires a
licensed dataset manifest, SHA-256 file hashes, model/strategy/config/code
identity, at least 1,600 aligned sessions, at least five walk-forward folds,
and explicit passing diagnostic attestations. Registration alone remains
`PENDING_INDEPENDENT_REVIEW`.

The evidence package must include a JSON validation report whose SHA-256 is
recorded in the package. The report binds model, strategy, configuration,
source commit and dataset licence identity, and contains the standardized
residual series, volatility forecast and chronological holdout returns and
forecasts. The registry recomputes VaR 99%, ES 97.5% and Kupiec holdout
coverage from those raw arrays; caller-supplied metric values are not trusted.
The report hash and recomputed outputs are checked again when evidence is read.

Approval requires an Ed25519 signature over the canonical evidence hash,
reviewer identity, approval timestamp and expiry. The reviewer public key must
be explicitly configured in `RISK_EVIDENCE_REVIEWER_PUBLIC_KEYS_JSON`, a JSON
object mapping reviewer IDs to base64-encoded 32-byte Ed25519 public keys.
Keep reviewer private keys offline; never put private keys in the repository,
application environment, or logs. Set `RISK_CALIBRATION_EVIDENCE_ROOT` to the
directory containing the licensed dataset files referenced by the manifest.
The registry rechecks approval signatures, expiry, dataset hashes, report
hashes and recomputed metrics at authorization time. Revocation is immutable,
stores its Ed25519 signature and trusted-key fingerprint, and re-verifies that
signature on every evidence read. Duplicate revocations are rejected.

The registry package must now include computed FHS tail metrics (VaR/ES)
and chronological holdout diagnostics. The FHS validator calculates tail
metrics from standardized residuals and volatility forecasts, and runs a
Kupiec unconditional-coverage test on aligned holdout returns. The portfolio
risk bridge compares those computed VaR/ES values with the existing frozen
Phase-1 limits. These computations are research diagnostics only: even a
passing risk assessment remains `REQUIRES_REVIEW`, cannot increase exposure,
and does not approve entries.

The final entry authority consumes the signed evidence and portfolio-risk
assessment. The separate independent paper-release approval remains a distinct
control; without its trusted signed evidence, the risk-model gate remains
non-passing and blocks all new paper entries. Do not manually edit the registry, inject a `VALID` status,
or weaken the final gate. No strategy or risk thresholds have been changed.

The position guardian now monitors fresh FYERS WebSocket ticks during routine
cycles and requests REST quotes/depth only when the socket is unavailable or
an exit needs verified executable depth. This reduces routine REST usage while
preserving fail-closed exit validation.

The automatic scanner can continue collecting FYERS research signals and
recording per-symbol rejection reasons while this gate is closed. Each cycle
also records WebSocket quote/candle coverage, scanner cadence gaps and the
local FYERS REST request budget. The dashboard exposes fresh quote coverage,
feed degradation and missed scan cycles. These are observational diagnostics:
a scan, a valid signal, or a healthy feed is not the same as an authorized
paper entry. Feed health audit is not a guarantee that every possible market
opportunity was detected. Never manufacture paper fills to make the
application appear operational.

## Independent paper-release approval

Calibration approval is not itself permission to start automatic paper entries.
The final authority also requires a separately registered and independently
signed paper-release package in `release/paper_release_registry.py`. Its
artifact manifest must include all six categories:

- source and configuration identity;
- the exact active calibration evidence ID and hash;
- full-session FYERS market-data continuity evidence;
- paper execution, fill and statutory-cost reconciliation;
- guardian stop, restart and recovery evidence;
- paper-trade performance evidence.

Each artifact is stored under `PAPER_RELEASE_EVIDENCE_ROOT` and verified by
SHA-256 on every final authorization. An independent reviewer signs the
canonical release hash using an Ed25519 key configured in
`PAPER_RELEASE_REVIEWER_PUBLIC_KEYS_JSON`. The reviewer must differ from the
submitter. Approvals are expiry-bound; revocations are signed and re-verified.
The paper-release gate never enables live orders. Do not create placeholder
artifacts or self-approve a package.

The readiness report distinguishes offline CI success from operational
readiness. It records `operational_readiness: NOT_VERIFIED` until the signed
calibration, independent paper-release, real FYERS session and end-to-end
paper-fill evidence have all been verified. An offline green test run is not
a claim that these runtime checks occurred.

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
