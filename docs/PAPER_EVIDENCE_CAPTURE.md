# Paper evidence capture and review

This document adds evidence collection for the current paper-only baseline. It
does not change strategy parameters, stop progression, position sizing, broker
connectivity or live-order permissions.

## 1. Profit-lock / trailing-stop diagnostics

For each closed strategy-managed paper trade, retain:
- the initial stop and initial rupee risk;
- timestamped bid/ask quotes (not LTP alone) through the exit;
- MFE and MAE in R, calculated from the executable side for the position;
- exit reason and stop level at exit;
- the maximum favourable executable-side excursion after exit over a
  predeclared observation window (for example, until the regular-session close);
- the observation-window end timestamp and any missing/stale quote intervals.

The key diagnostic is the fraction of break-even, locked-profit and trailing
stop exits whose post-exit excursion later reaches 2R and 3R. Report counts and
denominators, segmented by long/short, regime, time-of-day and strategy version.
This is descriptive evidence, not proof that a wider stop would have improved
net expectancy. Do not change the ladder from these counts alone.

## 2. True cost capture at ₹5,000 and ₹10,000

Record actual simulated order turnover and each cost component per leg:
brokerage, STT, exchange transaction charges, SEBI charges, GST, stamp duty,
other applicable charges, spread cost and slippage. Preserve the rate schedule,
source URL, retrieval date and broker plan used for each session. Do not hardcode
a brokerage plan assumption or treat a maximum per-order fee as the fee paid
for every small order.

For each trade calculate:
- gross P&L;
- total recorded costs, separately itemized;
- net P&L = gross P&L minus all recorded costs;
- total cost as a percentage of initial rupee risk;
- net R = net P&L / initial rupee risk.

The analyzer requires actual recorded amounts; it intentionally does not
invent current statutory rates or infer fill quality from LTP. Compare ₹5,000
and ₹10,000 capital cohorts only when the trade records actually identify the
equity and initial risk for each trade. This avoids presenting a hypothetical
fee example as measured performance.

## 3. Supervised full-session evidence

Keep one session-log row for every planned observation session, including
sessions with zero signals/trades. Record:
- date, app commit, strategy/config hash and operator;
- app start/stop timestamps and uptime;
- FYERS authentication/connection state (never record token or auth code);
- quote and depth request counts, stale/missing/rejected counts and rate limits;
- clock/NTP status, exchange calendar/instrument-master validation;
- scanner cycle count, signal count, entry/rejection counts and reason codes;
- paper order lifecycle counts (accepted, rejected, partially filled, closed);
- guardian/stop monitor gaps, database/journal integrity and restart/recovery tests;
- outages, manual intervention and unresolved incidents;
- explicit confirmation that no live broker order endpoint was called.

Use a predeclared range of market regimes and sufficient observations; do not
assume ten sessions automatically establish acceptance. A session with no
signals is still useful operational evidence, but is not a trade outcome.

## 4. Offline trade evidence analyzer

After exporting closed strategy-managed paper trades to CSV using the schema
below, run from the repository root:

```powershell
python scripts/analyze_paper_evidence.py .\path\to\paper_trades.csv --out artifacts/paper_evidence
```

The tool writes JSON and Markdown summaries. It never contacts FYERS, reads
credentials, creates trades, or changes configuration.

Required CSV columns:

```csv
trade_id,session_date,symbol,side,regime,strategy_version,commit_sha,exit_reason,initial_risk_inr,gross_pnl_inr,brokerage_inr,statutory_charges_inr,slippage_cost_inr,mfe_r,mae_r,post_exit_max_r
```

Allowed exit reason labels for profit-lock diagnostics:
`BREAK_EVEN_STOP`, `LOCKED_PROFIT_STOP`, `TRAILING_STOP`.
Other exit labels remain included in P&L analysis but not in that diagnostic.
The post-exit maximum must use executable-side quotes and the observation
window documented in the export; it must not be calculated from LTP alone.

## 5. Review and change control

The first baseline review should report:
- net expectancy and net R distribution after all recorded costs;
- cost drag at each capital cohort;
- profit-lock exit counts and later 2R/3R excursions;
- MAE/MFE distribution and stop/target outcomes;
- performance and operational failures by regime;
- number of sessions, trades and market regimes represented;
- data-quality exclusions and missing evidence.

Keep the existing strategy configuration locked while gathering the baseline.
Only after review should a separate, versioned experiment be proposed and
tested against a locked holdout. A paper result is not a live result and does
not establish profitability or release approval.
