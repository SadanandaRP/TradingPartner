# Paper-release evidence package preparation

This is the operator's evidence collection plan for a PAPER-only release.
It is not an approval and does not open the entry gate.

## 1. Create the empty package scaffold

From the repository root, with the virtual environment active:

```powershell
python scripts/prepare_paper_release_package.py
```

This creates `artifacts/paper_release_package/` with two JSON templates and
a warning file. The templates deliberately contain null/empty fields and are
not registrable evidence. The script refuses to overwrite existing templates.

Keep the evidence directory local and outside Git. Do not place FYERS tokens,
app secrets, OAuth codes, private signing keys, or account identifiers in it.

## 2. Calibration evidence (first independent review)

Complete `calibration_evidence.template.json` only after obtaining a properly
licensed, timestamped dataset and reproducible research run. Required evidence:

- At least 1,600 genuinely aligned sessions and at least five purged,
  chronological walk-forward folds.
- Immutable dataset files, their SHA-256 hashes, source/provider and licence
  documentation, and a validation report containing the actual standardized
  residuals, volatility forecasts, and chronological holdout returns/forecasts.
- Exact source commit, strategy version, frozen configuration hash, model
  identity, calibration/expiry timestamps and holdout period.
- Computed FHS tail metrics and holdout diagnostics reproduced by the registry.
- Independent reviewer identity and an Ed25519 signature from a trusted public
  key. The reviewer must not be the submitter; private keys stay offline.

The registry currently checks hashes, required fields, recomputed FHS outputs,
diagnostic attestations, expiry and signature. A hash proves file integrity,
not that a data licence is valid or that the dataset is authentic. The reviewer
must independently verify provider provenance, licence rights, data quality,
alignment, model methodology and the actual report before signing.

## 3. Six paper-release artifacts (second independent review)

Create genuine records for all six exact artifact names required by
`release/paper_release_registry.py`:

| Artifact name | Required contents |
|---|---|
| `source_and_configuration_identity` | Commit SHA, clean source identity, frozen strategy/configuration hash, paper-only settings and live-order-disabled verification. |
| `calibration_evidence` | Exact active calibration evidence ID/hash, validation report, reviewer approval and expiry. |
| `full_session_market_data_soak` | Full NSE session timestamps, expected/received symbols, quote/candle freshness, socket reconnects, gaps, REST fallback/quota events, clock and session verification. |
| `paper_execution_and_cost_reconciliation` | Signal-to-entry-to-exit journal trace; bid/ask/depth, quantity, tick size, fill assumptions, slippage and itemized applicable charges reconciled trade by trade. |
| `guardian_restart_and_recovery` | Open-position protection, stop/target events, process restart, socket loss/recovery, stale/missing data fail-closed behaviour and journal integrity. |
| `paper_trade_performance` | Closed strategy-managed paper trades across the predeclared sample/duration and market-regime criteria; gross/net P&L, costs, drawdown, R, MAE/MFE and reconciliation. Clearly report zero-trade/insufficient samples as insufficient. |

Each artifact must be a real file stored beneath the configured
`PAPER_RELEASE_EVIDENCE_ROOT`. Put its relative path and SHA-256 in the release
manifest. Do not use placeholder JSON, screenshots of mock data, synthetic
fills, or generated sample metrics as operational evidence.

## 4. Independent release review

After calibration has been independently approved and all six release artifacts
are complete:

1. Verify that the evidence refers to the exact deployed commit and frozen
   configuration.
2. Have a separate reviewer inspect the original records and reproduce the
   critical reconciliations.
3. The reviewer signs the canonical release hash using the trusted Ed25519
   private key kept offline. Configure only the corresponding public key in
   `PAPER_RELEASE_REVIEWER_PUBLIC_KEYS_JSON`.
4. Register the release evidence and verify the registry reports the signed,
   unexpired release as valid and bound to the active calibration evidence.
5. Re-run the readiness checks and confirm every operational gate is genuinely
   satisfied before enabling automatic PAPER entries.

Calibration approval and paper-release approval are separate controls.
Registration is not approval. A paper-release signature never enables live
broker orders; live orders remain hard-disabled.

## 5. Current automation boundary

The repository's offline test suite and daily scanner evidence collector can
collect software and runtime diagnostics. They cannot independently validate
data licensing, certify model methodology, observe a market session while the
PC is off, create genuine fills, or act as an independent reviewer. The
evidence package remains incomplete until those real records exist.

Do not tune strategy/risk parameters to improve the evidence. Preserve the
baseline until its predeclared evidence sample has been collected and reviewed.
