# v22 implementation status and safety boundary

This file began as a v22 specification/implementation snapshot. Treat it as a historical tranche record, not as a complete description of the current application.

## Policy primitives in the original tranche

- Canonical Decimal parsing and tick-alignment validation.
- Risk-limit precedence primitives.
- REST quota priority policy primitives.
- Client-side submission-rate limiter primitive.
- Seven-state market-regime classifier.
- Two-consecutive-candle session hysteresis primitive.

These controls are not a broker order gateway. Later application code has integrated additional local PAPER/RESEARCH services; see the current [Architecture](ARCHITECTURE.md) and [Strategy engine](STRATEGY_ENGINE.md) documents.

## Current application boundary

- Local loopback-only `LOCAL_DEV_ONLY`, PAPER/RESEARCH operation.
- FYERS read-only market data; live broker order placement is hard-disabled.
- Current-session 1m -> 5m -> 15m candle construction from observed socket ticks.
- Startup-owned fresh history preload and local cache reads by scanner/rolling indicators.
- Separate rolling-indicator, 300-second scanner and five-second guardian workers.
- Local simulated paper positions with independent final risk/market-data checks.
- 1× cash-funded sizing; no MIS leverage simulation.

## Not implemented or not independently verified

Production host isolation, durable token custody, broker order lifecycle, broker reconciliation, distributed fencing, watchdog takeover, licensed-data rights, independently calibrated FHS, execution-quality calibration, complete disaster recovery and independent production release approval remain outside the verified implementation boundary. The 22 release gates remain NOT_EVIDENCED.

## Safety invariants

- Keep `APP_ENV=LOCAL_DEV_ONLY`, `PAPER_ONLY=true`, loopback binding and `LIVE_ORDER_PLACEMENT_ENABLED=false`.
- FYERS integration remains read-only. Do not add order routes to the local app as part of a paper workflow.
- No credentials, tokens or private signing keys belong in the repository.
- No cross-machine automatic active-active failover.
- Code presence alone never passes a release gate.
