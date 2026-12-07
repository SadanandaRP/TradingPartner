"""Create an empty, explicitly non-evidentiary paper-release package scaffold.

This utility creates templates only. It never creates market data, fills,
performance results, signatures, reviewer keys, or approval records.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

REQUIRED_RELEASE_ARTIFACTS = (
    "source_and_configuration_identity",
    "calibration_evidence",
    "full_session_market_data_soak",
    "paper_execution_and_cost_reconciliation",
    "guardian_restart_and_recovery",
    "paper_trade_performance",
)


def build_templates() -> dict[str, dict]:
    calibration = {
        "TEMPLATE_STATUS": "TEMPLATE_ONLY_NOT_EVIDENCE",
        "schema_version": 1,
        "model_id": None,
        "model_version": None,
        "strategy_version": None,
        "configuration_hash": None,
        "source_commit": None,
        "dataset_license_id": None,
        "licensed_dataset": None,
        "aligned_sessions": None,
        "walk_forward_folds": None,
        "diagnostics": {
            "volatility": None, "correlation": None, "exceedance": None,
            "conditional_coverage": None, "tail_loss": None,
            "walk_forward": None, "holdout": None,
        },
        "calibrated_at": None,
        "expires_at": None,
        "dataset_manifest": [],
        "validation_report_path": None,
        "validation_report_hash": None,
        "holdout_period": None,
        "fhs_metrics": {},
        "holdout_diagnostics": {},
        "submitted_by": None,
    }
    release = {
        "TEMPLATE_STATUS": "TEMPLATE_ONLY_NOT_EVIDENCE",
        "schema_version": 1,
        "source_commit": None,
        "configuration_hash": None,
        "calibration_evidence_id": None,
        "calibration_evidence_hash": None,
        "submitted_by": None,
        "expires_at": None,
        "artifacts": [
            {"name": name, "relative_path": None, "sha256": None}
            for name in REQUIRED_RELEASE_ARTIFACTS
        ],
    }
    return {
        "calibration_evidence.template.json": calibration,
        "paper_release_evidence.template.json": release,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        default="artifacts/paper_release_package",
        help="Output directory (default: artifacts/paper_release_package)",
    )
    args = parser.parse_args()
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    for filename, payload in build_templates().items():
        target = output / filename
        if target.exists():
            raise FileExistsError(
                f"Refusing to overwrite existing evidence/template file: {target}"
            )
        target.write_text(
            json.dumps(payload, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        print(f"Created template: {target}")
    readme = output / "README.txt"
    if not readme.exists():
        readme.write_text(
            "TEMPLATE SCAFFOLD ONLY - NOT EVIDENCE AND NOT RELEASE APPROVAL.\n"
            "Do not register these templates. Replace fields only with genuine, "
            "independently verifiable records.\n"
            "See docs/PAPER_RELEASE_PACKAGE_TEMPLATE.md for artifact requirements.\n",
            encoding="utf-8",
        )
    print("No market data, trades, signatures, keys, or approvals were generated.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
