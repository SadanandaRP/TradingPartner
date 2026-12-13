# TradingPartner v21.9

Local-first trading research, governance and paper-execution dashboard with an optional FYERS read-only market-data connection.

## Safety boundary
- LOCAL_DEV_ONLY / PAPER / RESEARCH only. Live broker order placement is hard-disabled.
- The strategy scanner prefers validated FYERS Data Socket quotes and locally aggregated completed 5-minute/15-minute candles for the current session. Historical REST candles are requested on demand by scanner and research workflows for prior-session context and validated opening-prefix checks; there is no separate all-universe candle-history bootstrap worker. Provider history remains provenance-tagged and is never represented as socket-built current-session data. REST quote/depth checks remain separate entry-quality gates. The workflow fails closed when data is unavailable, stale, incomplete or recovering. Manual/legacy paper workflows are separate and must not be treated as FYERS strategy signals.
- Prefer a FYERS **non-trading app** for this integration. FYERS documents non-trading apps as allowing profile, transaction info, historical data and quotes/market data without order placement.
- Never commit credentials, OAuth tokens, Fernet keys or messaging secrets. Do not use this application for live trading decisions.

## Run on Windows
```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
python .\launch_pc_app.py
```
Open http://127.0.0.1:8501. Run tests with `pytest -q`.

## Configure the equity universe
Set `STOCK_UNIVERSE_SIZE` in your local `.env` to a whole number from `1` to `50`. The default is `50`. The app selects that many equities from the maintained, deterministic NIFTY 50 roster; index feeds (NIFTY 50 and India VIX) are additional instruments and are not included in this count. Restart the app after changing the value. All scanner, subscription, validation, API and dashboard coverage counts derive from this setting. Values outside the supported roster are rejected at startup rather than silently clamped.

## Configure FYERS read-only quotes
1. In FYERS API Dashboard, use a **non-trading app** and confirm its Redirect URL is exactly `http://127.0.0.1:8501/api/fyers/callback`. The app ID and app secret must belong to that app.
2. Edit your local `.env` (never `.env.example`) and set:
   ```env
   FYERS_APP_ID=your_app_id
   FYERS_APP_SECRET=your_app_secret
   FYERS_REDIRECT_URI=http://127.0.0.1:8501/api/fyers/callback
   ```
3. Restart the server, open the dashboard, and click **Connect FYERS**. Complete login on the official FYERS page.
4. The FYERS panel should show CONNECTED. Click **Refresh FYERS quotes** to request the sample NSE symbols. The read-only endpoint is `/api/fyers/quotes?symbols=NSE:RELIANCE-EQ,NSE:INFY-EQ`; status is `/api/fyers/status`.
5. FYERS access tokens expire daily at 6:30 AM. After expiry or a server restart, connect again.

### Token handling and limits
The access token is kept in server process memory only; it is not saved to disk, shown to the browser, or logged. Restarting the server clears it. OAuth state is one-time and expires after ten minutes. The integration includes one read-only FYERS Data Socket for the configured `STOCK_UNIVERSE_SIZE` equities plus NIFTY 50 and India VIX (equity depth reuses the same equity subscriptions). The constituent roster in `services/market_data.py` is dated 2026-12-08 and must be reviewed after official index rebalances. The socket pipeline builds local 1-minute, 5-minute and 15-minute candles from observed ticks, in sequential universe-wide timeframe passes, and validates exchange-time ordering. No separate startup history-bootstrap worker runs. Scanner and research jobs request historical context on demand through the shared REST budget. A separate FYERS Historical REST candle-recovery coordinator is implemented but dormant: `FYERS_CANDLE_RECOVERY_ENABLED=false` by default, no recovery worker is started, and no candle-gap repair is triggered until explicitly enabled. The live socket remains independent of any recovery request. Valid stream quotes reduce routine REST polling; final FYERS depth checks remain in place. Strategy-managed entries create simulated fills only in the local paper ledger. This is not a broker execution integration. No order-placement endpoint is added. Do not expose the local server to the internet.

## Executive intelligence dashboard
The Overview workspace includes a gold-standard executive snapshot with:
- Realized paper-ledger equity curve and realized peak-to-trough drawdown (closed positions only).
- Paper risk budget estimates: active stop risk, configured global stop-risk allowance, daily loss allowance and remaining budget. These are local-ledger estimates, not broker margin or live account risk.
- FYERS quote-quality and clock-health status, journal hash-chain verification, entry freeze status and release-gate evidence.
- Recent persisted journal events for signal/entry/rejection/exit traceability.
- A manually triggered FYERS-only research radar, separate from the automatic paper scanner.
- An automatic five-minute paper-scanner worker that sends each signal through the independent paper-entry authority and records per-symbol outcomes. It creates local simulated positions only when every final gate passes; it never places broker orders.
- Automatic refresh of the executive operational snapshot every 30 seconds; trade monitor refresh remains 30 seconds.

The equity curve is reconstructed from closed paper positions and is not a broker statement. The manual opportunity radar is research-only. The automatic paper scanner can report blocked/observe-only or reject every proposed entry when session, calendar, instrument, data-quality, health, risk-model or other final authority gates are not satisfied. No demo-data fallback is used.

## Included application features
FastAPI dashboard, FYERS-only NIFTY 50 equity research scanner, seven-state regime classifier and two-bar hysteresis, impulse/pullback/trigger research signals, risk-gated cash-funded paper entries, protective paper-position guardian, SQLite WAL with synchronous=FULL, SHA-256 event chain, experiment registry, backtest replay, walk-forward and portfolio stress research utilities, health and 22-gate visibility, CSV/JSON exports, optional FYERS OAuth, read-only Data Socket streaming, local candle aggregation and REST quote/history/depth fallback.

## v21.9 safety foundations added
- `research_governance/`: hypothesis/experiment records, canonical parameter hashes and reviewer-evidence decision primitives.
- `execution/`: conservative visible-depth book walking, limit-touch non-fill rule, latency/shortfall metrics and uncalibrated market-impact/slippage research primitives.
- `risk/`: FHS readiness states, stationary-block bootstrap research utility, concentration checks and portfolio liquidity stress checks.
- `monitoring/`: hard-failure market-data quality assessment and minimum-sample strategy-health/degradation diagnostics.
- `recovery/`: hierarchical persistent kill-switch primitives and staged rollback policy.
- `release/`: evidence-package completeness validator; completeness never authorizes live trading.
- New unit tests cover these isolated primitives.

These components are at different integration stages. Strategy-managed paper entries are routed through the central entry authority and a final paper-broker safety check, including FYERS source/depth, data quality, session, clock, journal and kill-switch checks. The risk-model authority deliberately remains INSUFFICIENT_DATA and blocks all new strategy-managed paper entries until calibrated FHS or independently reviewed Phase-1 fallback evidence is connected to a trusted registry. Other research/governance primitives must not be mistaken for broker reconciliation, calibrated FHS, a real L2 exchange simulator, signed immutable release approval, WhatsApp delivery or production disaster recovery.

## Not production complete
Encrypted durable token custody; licensed NSE data entitlement verification; production ExecutionGateway and OS fencing; watchdog takeover and broker reconciliation; true L2 queue-position/partial-fill calibration; calibrated execution-quality distributions; full validated FHS model with 1,600+ licensed aligned sessions and independent review; fully integrated portfolio liquidity and concentration approvals; verified FY 2026-27 statutory charges; WhatsApp delivery; immutable signed evidence and independent approval; complete 22-gate evidence; full-session FYERS Data Socket reliability validation; staged live rollout. The UI marks these as unavailable or NOT_EVIDENCED. A gate list is not a passed gate.

## Audit
SQLite is stored under `data/` and excluded from Git. Exports derive from the local paper ledger. Back up the database before testing recovery.

## Latest engineering audit

The source-level deep audit, current CI failures, identified data-feed/recovery risks, REST request-accounting notes, and safe remediation sequence are documented in [docs/DEEP_AUDIT_2026-12-11.md](docs/DEEP_AUDIT_2026-12-11.md). The audit does not claim unused code has been safely removed; repository-wide reference analysis is required before deletion.
