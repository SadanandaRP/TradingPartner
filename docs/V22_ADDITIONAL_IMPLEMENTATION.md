# Additional v22 software tranche

This tranche adds reusable policy primitives for quota governance, WebSocket health, IST session windows, candle-window construction, Decimal trigger/stop calculations, phase risk limits, loss throttles, and a fail-closed release-evidence registry.

These modules are not wired into broker order submission. They are not a substitute for broker plan documentation, licensed datasets, live feed integration, independent validation, or production operations.

Known deliberate gaps:
- Scanner still requires a licensed daily instrument-master feed, verified schema, rolling baseline store, licensed historical Parquet source, and provenance manifest.
- No official NSE holiday calendar is bundled; the session guard requires a maintained holiday set.
- No FYERS order endpoints are invoked. Broker orderbook/tradebook/positions reconciliation is not implemented.
- WebSocket policy is a monitor primitive, not an active socket client.
- Session policy reports clock windows only; it does not schedule tasks or guarantee holiday-aware operation.
- Strategy primitives do not implement full indicator history, purged nested validation, ranking, or an end-to-end scanner.
- Portfolio limits are configuration primitives; FHS, stationary bootstrap, correlation shrinkage/PSD projection, and account reconciliation still require data-backed implementations.
- Release gates remain NOT_EVIDENCED. A caller cannot mark them passed with booleans.
