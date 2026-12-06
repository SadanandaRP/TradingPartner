from __future__ import annotations

import base64
import hashlib
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from risk.calibration_registry import (
    approval_message, approve_evidence, get_active_evidence, register_evidence,
    revocation_message, revoke_evidence,
)


@pytest.fixture
def registry(tmp_path, monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    root = tmp_path / "licensed_dataset"
    root.mkdir()
    data = root / "returns.csv"
    data.write_text("date,return\n2020-01-01,0.001\n", encoding="utf-8")
    private = Ed25519PrivateKey.generate()
    public = private.public_key().public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    monkeypatch.setenv("RISK_EVIDENCE_REVIEWER_PUBLIC_KEYS_JSON", json.dumps({
        "independent-reviewer": base64.b64encode(public).decode("ascii")
    }))
    now = datetime.now(timezone.utc)
    stamp = now.isoformat()
    residuals = [str((i - 800) / 1000) for i in range(1600)]
    report = {
        "schema_version": 1,
        "model_id": "portfolio-fhs",
        "model_version": "1.0.0",
        "strategy_version": "baseline",
        "configuration_hash": "a" * 64,
        "source_commit": "b" * 40,
        "dataset_license_id": "LICENSE-TEST-001",
        "forecast_volatility_pct": "1.0",
        "standardized_residuals": residuals,
        "holdout": {
            "realized_returns_pct": ["0.1"] * 198 + ["-1.0"] * 2,
            "forecast_volatility_pct": ["1.0"] * 200,
        },
    }
    report_path = root / "validation-report.json"
    report_path.write_text(json.dumps(report, sort_keys=True), encoding="utf-8")
    evidence = {
        "schema_version": 1,
        "model_id": "portfolio-fhs",
        "model_version": "1.0.0",
        "strategy_version": "baseline",
        "configuration_hash": "a" * 64,
        "source_commit": "b" * 40,
        "dataset_license_id": "LICENSE-TEST-001",
        "licensed_dataset": True,
        "aligned_sessions": 1600,
        "walk_forward_folds": 5,
        "diagnostics": {
            "volatility": True, "correlation": True, "exceedance": True,
            "conditional_coverage": True, "tail_loss": True,
            "walk_forward": True, "holdout": True,
        },
        "calibrated_at": (now - timedelta(days=1)).isoformat(),
        "expires_at": (now + timedelta(days=30)).isoformat(),
        "dataset_manifest": [{
            "relative_path": "returns.csv",
            "sha256": hashlib.sha256(data.read_bytes()).hexdigest(),
        }],
        "validation_report_path": "validation-report.json",
        "validation_report_hash": hashlib.sha256(report_path.read_bytes()).hexdigest(),
        "holdout_period": "2024-01-01/2024-12-31",
        "fhs_metrics": {},
        "holdout_diagnostics": {},
    }
    submitted = register_evidence(conn, evidence=evidence, submitted_by="calibration-author",
                                  evidence_root=root)
    approval_at = stamp
    approval_expiry = (now + timedelta(days=7)).isoformat()
    message = approval_message(evidence_hash=submitted["evidence_hash"],
                               reviewer_id="independent-reviewer",
                               approved_at=approval_at, expires_at=approval_expiry)
    signature = base64.b64encode(private.sign(message)).decode("ascii")
    yield {
        "conn": conn, "root": root, "data": data, "private": private,
        "evidence": evidence, "report_path": report_path, "submitted": submitted,
        "approval_at": approval_at, "approval_expiry": approval_expiry,
        "signature": signature,
    }
    conn.close()


def approve(case, signature=None):
    return approve_evidence(
        case["conn"], evidence_id=case["submitted"]["evidence_id"],
        reviewer_id="independent-reviewer", approved_at=case["approval_at"],
        expires_at=case["approval_expiry"],
        signature_b64=signature or case["signature"],
    )


def test_registration_is_pending_and_never_authorizes(registry):
    assert registry["submitted"]["status"] == "PENDING_INDEPENDENT_REVIEW"
    assert registry["submitted"]["new_entries_allowed"] is False
    assert get_active_evidence(registry["conn"], evidence_root=registry["root"])["valid"] is False


def test_signed_independent_approval_is_verified_but_does_not_authorize_entries(registry):
    approved = approve(registry)
    assert approved["status"] == "APPROVED"
    active = get_active_evidence(registry["conn"], evidence_root=registry["root"])
    assert active["valid"] is True
    assert active["status"] == "VALID"
    assert active["portfolio_risk_assessment"]["passed"] is True
    assert active["portfolio_risk_assessment"]["new_entries_allowed"] is False
    assert active["exposure_increase_allowed"] is False


def test_untrusted_or_invalid_signature_is_rejected(registry, monkeypatch):
    monkeypatch.setenv("RISK_EVIDENCE_REVIEWER_PUBLIC_KEYS_JSON", "{}")
    with pytest.raises(ValueError, match="REVIEWER_PUBLIC_KEY_NOT_CONFIGURED"):
        approve(registry)
    monkeypatch.setenv("RISK_EVIDENCE_REVIEWER_PUBLIC_KEYS_JSON", json.dumps({
        "independent-reviewer": base64.b64encode(b"x" * 32).decode("ascii")
    }))
    with pytest.raises(ValueError, match="INVALID_REVIEWER_SIGNATURE"):
        approve(registry)


def test_submitter_cannot_approve_own_evidence(registry):
    with pytest.raises(ValueError, match="independent reviewer"):
        approve_evidence(
            registry["conn"], evidence_id=registry["submitted"]["evidence_id"],
            reviewer_id="calibration-author", approved_at=registry["approval_at"],
            expires_at=registry["approval_expiry"], signature_b64=registry["signature"],
        )


def test_tampered_dataset_fails_active_evidence_check(registry):
    approve(registry)
    registry["data"].write_text("tampered", encoding="utf-8")
    result = get_active_evidence(registry["conn"], evidence_root=registry["root"])
    assert result["valid"] is False
    assert result["status"] == "REQUIRES_REVIEW"


def revoke(case, reason="validation issue"):
    evidence_id = case["submitted"]["evidence_id"]
    revoked_at = datetime.now(timezone.utc).isoformat()
    message = revocation_message(evidence_id=evidence_id, reviewer_id="independent-reviewer",
                                 revoked_at=revoked_at, reason=reason)
    signature = base64.b64encode(case["private"].sign(message)).decode("ascii")
    return revoke_evidence(case["conn"], evidence_id=evidence_id,
                           revoked_by="independent-reviewer", reason=reason,
                           revoked_at=revoked_at, signature_b64=signature)


def test_revoked_evidence_is_never_active(registry):
    approve(registry)
    revoke(registry)
    result = get_active_evidence(registry["conn"], evidence_root=registry["root"])
    assert result["valid"] is False
    assert result["reason"] == "NO_APPROVED_CALIBRATION_EVIDENCE"


def test_insufficient_sample_and_failed_diagnostic_are_rejected(registry):
    evidence = dict(registry["evidence"])
    evidence["aligned_sessions"] = 1599
    with pytest.raises(ValueError, match="1600"):
        register_evidence(registry["conn"], evidence=evidence, submitted_by="author",
                          evidence_root=registry["root"])
    evidence = dict(registry["evidence"])
    evidence["diagnostics"] = dict(evidence["diagnostics"], holdout=False)
    with pytest.raises(ValueError, match="diagnostics"):
        register_evidence(registry["conn"], evidence=evidence, submitted_by="author",
                          evidence_root=registry["root"])


def test_manifest_rejects_path_traversal(registry):
    evidence = dict(registry["evidence"])
    evidence["dataset_manifest"] = [{"relative_path": "../outside.csv", "sha256": "0" * 64}]
    with pytest.raises(ValueError, match="outside evidence root"):
        register_evidence(registry["conn"], evidence=evidence, submitted_by="author",
                          evidence_root=registry["root"])


def test_evidence_cannot_be_approved_twice_or_after_revocation(registry):
    approve(registry)
    with pytest.raises(ValueError, match="immutable"):
        approve(registry)
    revoke(registry, reason="revoke")
    # Existing approval remains in the append-only log, but revocation wins.
    assert get_active_evidence(registry["conn"], evidence_root=registry["root"])["valid"] is False


def test_revocation_requires_trusted_reviewer_signature(registry):
    revoked_at = datetime.now(timezone.utc).isoformat()
    with pytest.raises(ValueError, match="REVIEWER_PUBLIC_KEY_NOT_CONFIGURED"):
        registry["conn"].execute("SELECT 1")
        revoke_evidence(
            registry["conn"], evidence_id=registry["submitted"]["evidence_id"],
            revoked_by="unknown-reviewer", reason="revoke", revoked_at=revoked_at,
            signature_b64="invalid",
        )


def test_validation_report_hash_and_raw_data_are_verified(registry):
    approve(registry)
    active = get_active_evidence(registry["conn"], evidence_root=registry["root"])
    assert active["valid"] is True
    assert active["aligned_sessions"] == 1600
    registry["report_path"].write_text('{"tampered":true}', encoding="utf-8")
    invalid = get_active_evidence(registry["conn"], evidence_root=registry["root"])
    assert invalid["valid"] is False
    assert "INVALID" in invalid["reason"]


def test_revocation_signature_is_reverified_on_every_read(registry):
    approve(registry)
    revoke(registry)
    registry["conn"].execute(
        "UPDATE risk_calibration_revocations SET signature_b64='tampered' WHERE evidence_id=?",
        (registry["submitted"]["evidence_id"],),
    )
    result = get_active_evidence(registry["conn"], evidence_root=registry["root"])
    assert result["valid"] is False
    assert "INVALID" in result["reason"]


def test_duplicate_revocation_is_rejected(registry):
    approve(registry)
    revoke(registry)
    with pytest.raises(ValueError, match="already exists"):
        revoke(registry)
