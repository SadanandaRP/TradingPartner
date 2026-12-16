# Additional v22 software tranche — historical scope

This document records the original v22 policy-primitives tranche. It is a historical implementation note, not the current operational architecture or a complete feature list.

The tranche introduced reusable policy primitives for quota governance, WebSocket health, IST session windows, candle-window construction, Decimal trigger/stop calculations, phase risk limits, loss throttles and fail-closed release-evidence handling.

## Current integration note

Subsequent application work added an active FYERS read-only socket/candle pipeline, startup-owned history preload, rolling-indicator worker, automatic research scanner, local paper broker and guardian. The presence of the original policy primitives should not be confused with production broker execution or independent validation.

The following remain outside the implemented live-broker boundary:
- Broker order submission, modification, cancellation and broker-side reconciliation.
- Production ExecutionGateway, distributed fencing and watchdog takeover.
- Licensed dataset acquisition and independent strategy calibration.
- Fully calibrated FHS/portfolio stress approval and signed production release.
- Guaranteed guardian operation through machine, network or provider failure.

Current runtime behaviour is described in [Architecture](ARCHITECTURE.md), [Strategy engine](STRATEGY_ENGINE.md) and [README](../README.md). Release gates remain NOT_EVIDENCED.
