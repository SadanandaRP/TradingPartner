# TradingPartner v21.9

Local-first trading research, governance and paper-execution dashboard.

## Safety boundary
- LOCAL_DEV_ONLY / PAPER / RESEARCH only. Live broker order placement is hard-disabled.
- Quotes are deterministic demo data, not licensed market data. Fills are simplified bid/ask simulations, not exchange queue simulation.
- Never commit credentials, OAuth tokens, Fernet keys or messaging secrets. Do not use this application for live trading decisions.

## Run on Windows
```powershell
py -3.11 -m venv .venv
.venv\\Scripts\\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
uvicorn app:app --host 127.0.0.1 --port 8501
```
Open http://127.0.0.1:8501. Run tests with `pytest -q`.

## Included
FastAPI dashboard, demo scanner, seven-state regime rules, paper position workflow, SQLite WAL with synchronous=FULL, SHA-256 event chain, experiment registry, basic risk pre-check, health and 22-gate visibility, CSV/JSON exports.

## Not production complete
FYERS OAuth and encrypted token custody; licensed NSE data; production ExecutionGateway and OS fencing; watchdog takeover and broker reconciliation; true L2 queue/partial-fill simulation; calibrated execution-quality distributions; full FHS and bootstrap validation; portfolio liquidity stress; verified FY 2026-27 statutory charges; WhatsApp delivery; immutable signed evidence and independent approval; complete 22-gate test evidence; staged rollout and rollback. The UI marks these as unavailable or NOT_EVIDENCED. A gate list is not a passed gate.

## OAuth redirect
Do not assume `https://127.0.0` is valid. Use only the exact callback URI registered and approved by FYERS, including scheme, loopback host, port and callback path. OAuth is not initiated by this build.

## Audit
SQLite is stored under `data/` and excluded from Git. Exports derive from the local paper ledger. Back up the database before testing recovery.
