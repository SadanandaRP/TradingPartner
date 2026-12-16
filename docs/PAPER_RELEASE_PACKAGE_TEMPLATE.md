# Paper-release evidence package preparation

This is an evidence-collection template for a local PAPER-only research release. It is not approval, does not open the entry gate and never enables live broker orders.

## 1. Create the package scaffold

From the repository root:

```powershell
python scripts/prepare_paper_release_package.py
```

The script creates local templates under `artifacts/paper_release_package/`. Keep evidence local and outside Git. Never include FYERS tokens, app secrets, OAuth codes, private signing keys or account identifiers.

## 2. Calibration evidence

Calibration is not currently established merely because the registry or validation code exists. Any future calibration package must contain licensed, timestamped data, immutable file hashes, exact source/config/model identity, reproducible chronological validation, computed FHS outputs, expiry and independent reviewer evidence/signature. A hash proves file integrity, not data provenance, licensing or methodology.

## 3. Paper-release evidence

The registry's required artifact names and schema in `release/paper_release_registry.py` are authoritative. Evidence should cover:
- source commit, frozen configuration and paper-only/live-orders-disabled settings;
- calibration evidence identity and independent review, where applicable;
- full-session FYERS market-data soak and feed/candle quality;
- signal-to-paper-entry-to-exit journal trace, executable quote/depth, fill assumptions and itemized costs;
- guardian, restart, shutdown and recovery behaviour;
- closed strategy-managed paper performance with gross/net P&L, costs, drawdown, R, MAE/MFE and adequate sample/regime coverage.

Use real records beneath the configured evidence root. Do not use placeholder JSON, mock screenshots, synthetic fills or generated sample metrics as operational evidence. Report zero trades or insufficient samples as insufficient evidence.

## 4. Independent review and release boundary

Bind every artifact to the exact source commit and frozen configuration. A separate reviewer must inspect original records and reproduce critical reconciliations. Registration is not approval. Release gates remain NOT_EVIDENCED until genuine evidence and required independent review exist. A paper-release signature cannot enable live broker orders.

## 5. Current automation boundary

Offline tests and runtime evidence collectors can record software and local-session diagnostics. They cannot validate data licensing, guarantee observation while the PC is off, create genuine broker fills, prove profitability or replace an independent reviewer.
