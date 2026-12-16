# Paper evidence capture and review

This document defines evidence to collect from the current local PAPER workflow. It does not change strategy settings, position sizing, stop progression, broker connectivity or live-order permissions.

## 1. Trade and guardian diagnostics

For every closed strategy-managed paper trade, retain:
- initial entry, stop and rupee risk;
- timestamped executable-side quote/depth observations used by the guardian;
- MFE and MAE in R, based on the executable side for the position;
- stop progression, exit reason and stop level at exit;
- post-exit excursion over a predeclared observation window, if collected;
- observation-window end and missing/stale quote intervals.

Report counts and denominators by long/short, regime, time-of-day and strategy version. Post-exit excursions are descriptive only; they do not prove a wider stop would improve net expectancy. Do not change stop logic from descriptive counts alone.

## 2. Costs and capital cohorts

Record actual simulated turnover and each applicable cost component per trade/leg: brokerage, STT, exchange transaction charges, SEBI charges, GST, stamp duty, spread cost and slippage. Preserve the rate schedule, source, retrieval date and broker plan used for the estimate. Do not describe configured estimates as verified exchange charges.

Calculate gross P&L, itemized costs, net P&L, total cost as a percentage of initial rupee risk and net R. Compare capital cohorts only when each trade record identifies its actual configured equity, quantity and initial risk. The configured starting capital is read from `PAPER_STARTING_CAPITAL`; the code does not silently assume a capital amount.

## 3. Supervised session evidence

Keep one row for every planned observation session, including zero-signal sessions. Record:
- date, app commit, strategy/config hash and operator;
- app start/stop and uptime;
- FYERS connection state (never token/auth code);
- quote/depth request counts, stale/missing/rejected counts and rate-limit events;
- clock/calendar/instrument-master validation;
- scanner cycles, signals, paper entries/rejections and reason codes;
- paper position lifecycle and guardian gaps;
- database/journal integrity, restarts and unresolved incidents;
- explicit confirmation that no broker order endpoint was called.

A zero-signal session is operational evidence, not a trade outcome. Do not treat a fixed number of sessions as proof of acceptance without a predeclared sample and regime plan.

## 4. Offline evidence analysis

Use the repository's evidence analyzer only with its documented input schema and actual persisted trade records. Do not fabricate fills, costs, MAE/MFE or post-exit marks. The analyzer must remain offline and must not authenticate with FYERS or change strategy configuration.

## 5. Review and change control

Report net expectancy and net R after recorded costs, cost drag, stop/exit outcomes, MAE/MFE, drawdown, operational failures, number of sessions/trades/regimes and missing evidence. Keep the current baseline locked while collecting evidence. Any proposed strategy or risk change must be a separate, versioned experiment reviewed against a locked holdout. Paper results are not live results and do not establish profitability.
