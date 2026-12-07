from __future__ import annotations

import base64
import hashlib
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from release.paper_release_registry import (
    REQUIRED_ARTIFACTS, approval_message, approve_release,
    get_active_paper_release, register_release_evidence,
    revocation_message, revoke_release,
)


@pytest.fixture
def paper_release(tmp_path, monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    root = tmp_path / "release"
    root.mkdir()
    artifacts = []
    for index, name in enumerate(REQUIRED_ARTIFACTS):
        path = root / f"{name}.json"
        path.write_text(json.dumps({"artifact": name, "result": "evidence", "index": index}), encoding="utf-8")
        artifacts.append({
            "name": name, "relative_path": path.name,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        })
    private = Ed25519PrivateKey.generate()
    public = private.public_key().public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    monkeypatch.setenv("PAPER_RELEASE_REVIEWER_PUBLIC_KEYS_JSON", json.dumps({
        "independent-paper-reviewer": base64.b64encode(public).decode("ascii")
    }))
    now = datetime.now(timezone.utc)
    evidence = {
        "schema_version": 1,
        "source_commit": "a" * 40,
        "configuration_hash": "b" * 64,
        "calibration_evidence_id": "RISK-TEST-001",
        "calibration_evidence_hash": "c" * 64,
        "submitted_by": "paper-test-author",
        "expires_at": (now + timedelta(days=30)).isoformat(),
        "artifacts": artifacts,
    }
    submitted = register_release_evidence(conn, evidence=evidence, evidence_root=root)
    approved_at = now.isoformat()
    expires_at = (now + timedelta(days=7)).isoformat()
    signature = base64.b64encode(private.sign(approval_message(
        release_hash=submitted["release_hash"],
        reviewer_id="independent-paper-reviewer",
        approved_at=approved_at, expires_at=expires_at,
    ))).decode("ascii")
    yield {
        "conn": conn, "root": root, "private": private, "evidence": evidence,
        "submitted": submitted, "approved_at": approved_at,
        "expires_at": expires_at, "signature": signature,
        "calibration": {
            "valid": True, "evidence_id": evidence["calibration_evidence_id"],
            "evidence_hash": evidence["calibration_evidence_hash"],
        },
    }
    conn.close()


def approve(case):
    return approve_release(
        case["conn"], release_id=case["submitted"]["release_id"],
        reviewer_id="independent-paper-reviewer",
        approved_at=case["approved_at"], expires_at=case["expires_at"],
        signature_b64=case["signature"],
    )


def test_paper_release_registration_waits_for_independent_approval(paper_release):
    assert paper_release["submitted"]["status"] == "PENDING_INDEPENDENT_REVIEW"
    result = get_active_paper_release(
        paper_release["conn"], evidence_root=paper_release["root"],
        calibration_evidence=paper_release["calibration"],
    )
    assert result["valid"] is False
    assert result["status"] == "NOT_APPROVED"


def test_signed_paper_release_requires_matching_calibration(paper_release):
    approve(paper_release)
    result = get_active_paper_release(
        paper_release["conn"], evidence_root=paper_release["root"],
        calibration_evidence=paper_release["calibration"],
    )
    assert result["valid"] is True
    assert result["new_entries_allowed"] is True
    assert result["live_orders_enabled"] is False
    mismatch = get_active_paper_release(
        paper_release["conn"], evidence_root=paper_release["root"],
        calibration_evidence={"valid": True, "evidence_id": "OTHER", "evidence_hash": "d" * 64},
    )
    assert mismatch["valid"] is False


def test_paper_release_artifact_tampering_fails_closed(paper_release):
    approve(paper_release)
    (paper_release["root"] / paper_release["evidence"]["artifacts"][0]["relative_path"]).write_text("tampered")
    result = get_active_paper_release(
        paper_release["conn"], evidence_root=paper_release["root"],
        calibration_evidence=paper_release["calibration"],
    )
    assert result["valid"] is False
    assert "INVALID" in result["reason"]


def test_paper_release_revocation_is_signed_and_reverified(paper_release):
    approve(paper_release)
    release_id = paper_release["submitted"]["release_id"]
    revoked_at = datetime.now(timezone.utc).isoformat()
    reason = "validation report corrected"
    signature = base64.b64encode(paper_release["private"].sign(revocation_message(
        release_id=release_id, reviewer_id="independent-paper-reviewer",
        revoked_at=revoked_at, reason=reason,
    ))).decode("ascii")
    revoke_release(
        paper_release["conn"], release_id=release_id,
        reviewer_id="independent-paper-reviewer", revoked_at=revoked_at,
        reason=reason, signature_b64=signature,
    )
    result = get_active_paper_release(
        paper_release["conn"], evidence_root=paper_release["root"],
        calibration_evidence=paper_release["calibration"],
    )
    assert result["valid"] is False
    assert result["status"] == "REVOKED"
    with pytest.raises(ValueError, match="immutable"):
        revoke_release(
            paper_release["conn"], release_id=release_id,
            reviewer_id="independent-paper-reviewer", revoked_at=revoked_at,
            reason=reason, signature_b64=signature,
        )
