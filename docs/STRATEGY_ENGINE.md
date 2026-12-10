# TradingPartner strategy engine — PR #4

## Implemented on this branch

### Data and universe
- 50 configured NIFTY 50 NSE cash-equity symbols with coarse sector buckets and a five-symbol-per-sector ranking cap.
- FYERS REST quotes and historical 5-minute, 15-minute and daily candles only; no synthetic or demo fallback.
- Fresh two-sided quotes are required for entries and position management.
- Normalized local FYERS instrument-master file supplies per-symbol tick sizes. Active-equity count is checked against the configured rolling baseline.
- NSE holiday calendar is loaded from a local JSON file. Missing/stale calendar or missing instrument master blocks scans and entries.

### Market filters and signal engine
- NIFTY 50 trend, ADX14, live India VIX and breadth from the configured 50-stock universe.
- Two distinct completed 5-minute bars must confirm a bullish/bearish market regime.
- 20 completed sessions with at least 72 of 75 expected 5-minute bars per session.
- Price range INR 150–3,500, average 20-day turnover >= INR 5 crore, live spread <= 0.08%, opening gap exclusion, 5-per-sector ranking.
- Stock-vs-NIFTY 20-session relative strength, turnover/spread liquidity score, ADR score and intraday relative volume.
- 5-minute EMA20, ATR14, RSI14, ADX14, session-reset VWAP, impulse/pullback/trigger checks.
- Structural stop uses pullback extreme +/- 0.50 ATR, tick-rounded, bounded by max(ATR, 0.45% price) and min(2.5 ATR, 1.50% price).
- At least 1.8R runway is required; available target runway is capped at 10R.
- Weighted score: regime 20, relative strength 15, structure 20, momentum 15, RVOL 10, pullback 10, liquidity 10; threshold 75.

### Paper execution and protection
- POST /api/strategy/paper-run manually triggers a scan and risk-gated paper entries.
- Set PAPER_AUTO_ENTRY_ENABLED=true in local .env to opt into automatic paper scans every five minutes. Default is false.
- Paper sizing is cash-funded only: 0.50% equity risk, 98% available-cash cap, 1% participation cap, max two open positions, max two daily losses, 1.50% daily realized-loss cap, max 1.00% stop distance and minimum 1.8R target.
- One entry per symbol per day; no duplicate open position in the same symbol.
- Persisted peak-R and initial stop; at +1.55R move to break-even plus estimated friction; at +2R lock 1.80R; at +2.5R lock 2.15R; from +3R trail peak minus 0.45R; maximum stop progression is capped at 10R.
- Background worker checks strategy-managed paper positions every five seconds and performs EOD square-off from 15:12 IST when a fresh FYERS quote is available.
- All paper actions are journalled. Live broker order submission remains disabled.

### Research and risk analysis
- OHLC replay endpoint: POST /api/strategy/backtest/replay. It simulates a supplied point-in-time signal stream; it does not itself generate signals from historical candles.
- Outcome metrics: POST /api/strategy/validate/outcomes reports expectancy, win rate, profit factor, historical VaR/ES, IID bootstrap confidence interval and a simple ruin simulation.
- Chronological split: POST /api/strategy/validate/walk-forward keeps a locked tail holdout separate and applies an embargo between folds.
- Portfolio historical stress: POST /api/strategy/portfolio/stress calculates historical VaR/ES and correlation from aligned return arrays.

## Required local configuration

1. Copy data/nse_holidays.example.json to data/nse_holidays.json and fill it with official NSE cash-market holidays for the current calendar year. Refresh it each year. The example is deliberately empty and will fail closed.
2. Copy data/fyers_instrument_master.example.csv to data/fyers_instrument_master.csv. Populate it with the complete, normalized NSE cash-equity instrument master from an authorized FYERS source; do not use the one-row example as a production master.
3. Set NSE_ACTIVE_EQUITY_BASELINE to the reviewed rolling 20-session active-equity count.
4. Keep PAPER_AUTO_ENTRY_ENABLED=false until local FYERS smoke tests and independent review are complete. Automatic entries are PAPER-only and use cash sizing; no MIS leverage is assumed.
5. FYERS credentials remain local, access token remains in process memory, and all requests are read-only.

## Explicitly not production-approved

- No news/earnings/event calendar provider is wired; event blackouts require a validated local feed.
- MIS leverage, broker margin, actual brokerage/taxes, market impact and slippage are not independently calibrated. Cash-only paper sizing avoids assumed leverage but does not reproduce broker fills.
- Historical replay consumes externally generated timestamped signals; a complete point-in-time strategy signal generator across historical dates is not included.
- Walk-forward split and IID bootstrap are research utilities, not purged nested optimization or an independent locked-holdout acceptance test.
- Historical portfolio stress depends on supplied aligned daily returns; no licensed point-in-time full universe history is bundled.
- The background guardian requires the local app process, a connected FYERS session and fresh quotes. It cannot guarantee exits during internet, power, FYERS or machine failure.
- NSE calendar, normalized instrument master and sector classification must be maintained and reviewed by the operator.
- All release-evidence gates remain NOT_EVIDENCED. This branch is not production-ready and does not authorize live orders.

## Validation
- Tests are added for indicators, VWAP session reset, quote freshness, scanner sector cap, risk sizing, paper stop ladder, replay, bootstrap, walk-forward and portfolio stress.
- GitHub Actions must pass on the latest head, followed by a local FYERS-connected smoke test. No test or live-data result should be inferred from a code commit alone.
