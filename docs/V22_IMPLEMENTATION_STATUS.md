# v22 implementation status and safety boundary

This repository is currently a local-first PAPER/RESEARCH prototype. The v22 specification is an acceptance target, not a statement that the system is production-ready.

## Implemented in this tranche

- Canonical Decimal parsing rejects raw Python floats and exponent notation.
- Decimal tick-alignment validation.
- Strict risk-limit precedence: min(global, phase, account).
- Cumulative REST quota priority ceilings (P0 85%, P1 80%, P2 65%).
- Conservative client-side sliding one-second submission limiter (maximum 6).
- Seven-state market regime classifier with abnormal-market and high-volatility precedence.
- Two-consecutive-candle session hysteresis primitive.

These are pure controls and are not connected to any broker order endpoint.

## Not implemented / not verified

The following require separate engineering and evidence and must remain disabled until completed:

- Production host isolation, restricted service account, Fernet token custody, OS permissions, NTP dual-clock monitoring.
- Dedicated ExecutionGateway process, OS PID lock, fencing/generation persistence, serialized dispatcher, watchdog takeover and process-termination recovery.
- Broker order submission, mutation, cancellation, emergency exits, ambiguous-request reconciliation and broker order/trade/position matching.
- FYERS plan-specific quota tariffs, 429 circuit breaker, WebSocket governance, licensed NSE instrument master and licensed historical data ingestion.
- Scanner, 20-session completeness gate, market-regime feed integration, impulse/retracement signals, structural stops, obstacle runway and deterministic ranking.
- NSE holiday/session scheduler, 14:45 freeze, EOD square-off, WhatsApp reporting.
- Field-level funds/holdings/positions reconciliation, participation reservations, portfolio budgets, FHS/bootstrap, slippage and FY 2026-27 tax configuration.
- Profit-lock step ladder and all five release-gate evidence packages.

## Safety invariants

- LOCAL_DEV_ONLY must remain loopback-bound and PAPER/RESEARCH-only.
- FYERS integration remains read-only. Do not add order routes to the local application.
- No production secrets, tokens, Fernet keys, or broker credentials belong in this repository.
- No cross-machine automatic active-active failover.
- Release gates cannot be passed by code presence alone; they require licensed data, broker approval, operational measurements, and independently reproducible evidence.
