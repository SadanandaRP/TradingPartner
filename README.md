# TradingPartner v21.9

Local-first trading research, governance and paper-execution dashboard with an optional FYERS read-only market-data connection.

## Safety boundary
- LOCAL_DEV_ONLY / PAPER / RESEARCH only. Live broker order placement is hard-disabled.
- The strategy scanner and strategy-managed paper-entry workflow request FYERS REST quotes and historical candles; they fail closed when FYERS data is unavailable or stale. Manual/legacy paper workflows are separate and must not be treated as FYERS strategy signals.
- Prefer a FYERS **non-trading app** for this integration. FYERS documents non-trading apps as allowing profile, transaction info, historical data and quotes/market data without order placement.
- Never commit credentials, OAuth tokens, Fernet keys or messaging secrets. Do not use this application for live trading decisions.

## Run on Windows
```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
uvicorn app:app --host 127.0.0.1 --port 8501
```
Open http://127.0.0.1:8501. Run tests with `pytest -q`.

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
The access token is kept in server process memory only; it is not saved to disk, shown to the browser, or logged. Restarting the server clears it. OAuth state is one-time and expires after ten minutes. This first integration is REST quote retrieval, not a streaming DataSocket feed. The strategy scanner uses FYERS read-only quotes and historical candles. Strategy-managed paper entries use fresh FYERS quotes for simulated fills; the paper ledger is local. This is not a broker execution integration. No order-placement endpoint is added. Do not expose the local server to the internet.

## Executive intelligence dashboard
The Overview workspace includes a gold-standard executive snapshot with:
- Realized paper-ledger equity curve and realized peak-to-trough drawdown (closed positions only).
- Paper risk budget estimates: active stop risk, configured global stop-risk allowance, daily loss allowance and remaining budget. These are local-ledger estimates, not broker margin or live account risk.
- FYERS quote-quality and clock-health status, journal hash-chain verification, entry freeze status and release-gate evidence.
- Recent persisted journal events for signal/entry/rejection/exit traceability.
- A manually triggered FYERS-only opportunity radar. It calls the research scanner and never opens a position or places an order.
- Automatic refresh of the executive operational snapshot every 30 seconds; trade monitor refresh remains 5 seconds.

The equity curve is reconstructed from closed paper positions and is not a broker statement. The opportunity radar is research-only and may report blocked/observe-only when market session, calendar, instrument master, data freshness or scanner prerequisites are not satisfied. No demo-data fallback is used.

## Included application features
FastAPI dashboard, FYERS-only 25-symbol research scanner, seven-state regime classifier and two-bar hysteresis, impulse/pullback/trigger research signals, risk-gated cash-funded paper entries, protective paper-position guardian, SQLite WAL with synchronous=FULL, SHA-256 event chain, experiment registry, backtest replay, walk-forward and portfolio stress research utilities, health and 22-gate visibility, CSV/JSON exports, optional FYERS OAuth and read-only REST quotes.

## v21.9 safety foundations added
- `research_governance/`: hypothesis/experiment records, canonical parameter hashes and reviewer-evidence decision primitives.
- `execution/`: conservative visible-depth book walking, limit-touch non-fill rule, latency/shortfall metrics and uncalibrated market-impact/slippage research primitives.
- `risk/`: FHS readiness states, stationary-block bootstrap research utility, concentration checks and portfolio liquidity stress checks.
- `monitoring/`: hard-failure market-data quality assessment and minimum-sample strategy-health/degradation diagnostics.
- `recovery/`: hierarchical persistent kill-switch primitives and staged rollback policy.
- `release/`: evidence-package completeness validator; completeness never authorizes live trading.
- New unit tests cover these isolated primitives.

These are **foundational, not end-to-end integrated production features**. Several outputs deliberately return research-only/degraded/insufficient states. They are not connected to the order-entry path as complete hard gates and do not constitute broker reconciliation, calibrated FHS, a real L2 exchange simulator, signed immutable release approval, WhatsApp delivery or production disaster recovery.

## Not production complete
Encrypted durable token custody; licensed NSE data entitlement verification; production ExecutionGateway and OS fencing; watchdog takeover and broker reconciliation; true L2 queue-position/partial-fill calibration; calibrated execution-quality distributions; full validated FHS model with 1,600+ licensed aligned sessions and independent review; fully integrated portfolio liquidity and concentration approvals; verified FY 2026-27 statutory charges; WhatsApp delivery; immutable signed evidence and independent approval; complete 22-gate test evidence; streaming market data; staged live rollout. The UI marks these as unavailable or NOT_EVIDENCED. A gate list is not a passed gate.

## Audit
SQLite is stored under `data/` and excluded from Git. Exports derive from the local paper ledger. Back up the database before testing recovery.
