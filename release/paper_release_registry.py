"""Independent, signed PAPER-only release approval registry.

This is a separate gate from model calibration. It verifies immutable evidence
artifacts and an independent Ed25519 approval; it never enables live orders.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone
from core.time_utils import require_aware
from pathlib import Path
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

SCHEMA_VERSION = 1
REQUIRED_ARTIFACTS = (
    "source_and_configuration_identity",
    "calibration_evidence",
    "full_session_market_data_soak",
    "paper_execution_and_cost_reconciliation",
    "guardian_restart_and_recovery",
    "paper_trade_performance",
)


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _hash(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _utc(value: str, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} is required")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field} must include a timezone")
    return parsed.astimezone(timezone.utc)


def _trusted_keys() -> dict[str, bytes]:
    try:
        raw = json.loads(os.environ.get("PAPER_RELEASE_REVIEWER_PUBLIC_KEYS_JSON", "{}"))
        if not isinstance(raw, dict):
            return {}
        return {key: base64.b64decode(value, validate=True)
                for key, value in raw.items()
                if isinstance(key, str) and isinstance(value, str)}
    except Exception:
        return {}


def _verify(reviewer_id: str, message: bytes, signature_b64: str) -> tuple[bool, str]:
    key = _trusted_keys().get(reviewer_id)
    if not key or len(key) != 32:
        return False, "PAPER_RELEASE_REVIEWER_KEY_NOT_CONFIGURED"
    try:
        Ed25519PublicKey.from_public_bytes(key).verify(
            base64.b64decode(signature_b64, validate=True), message
        )
    except (InvalidSignature, ValueError, TypeError):
        return False, "INVALID_PAPER_RELEASE_SIGNATURE"
    return True, hashlib.sha256(key).hexdigest()


def approval_message(*, release_hash: str, reviewer_id: str,
                     approved_at: str, expires_at: str) -> bytes:
    return _canonical({
        "purpose": "TRADINGPARTNER_PAPER_RELEASE_APPROVAL_V1",
        "release_hash": release_hash, "reviewer_id": reviewer_id,
        "approved_at": approved_at, "expires_at": expires_at,
    }).encode("utf-8")


def revocation_message(*, release_id: str, reviewer_id: str,
                       revoked_at: str, reason: str) -> bytes:
    return _canonical({
        "purpose": "TRADINGPARTNER_PAPER_RELEASE_REVOCATION_V1",
        "release_id": release_id, "reviewer_id": reviewer_id,
        "revoked_at": revoked_at, "reason": reason,
    }).encode("utf-8")


def initialize(conn) -> None:
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS paper_release_evidence (
      release_id TEXT PRIMARY KEY, evidence_json TEXT NOT NULL,
      evidence_hash TEXT NOT NULL, submitted_by TEXT NOT NULL,
      submitted_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS paper_release_approvals (
      approval_id TEXT PRIMARY KEY, release_id TEXT NOT NULL UNIQUE,
      reviewer_id TEXT NOT NULL, approved_at TEXT NOT NULL,
      expires_at TEXT NOT NULL, signature_b64 TEXT NOT NULL,
      public_key_fingerprint TEXT NOT NULL,
      FOREIGN KEY(release_id) REFERENCES paper_release_evidence(release_id)
    );
    CREATE TABLE IF NOT EXISTS paper_release_revocations (
      revocation_id TEXT PRIMARY KEY, release_id TEXT NOT NULL UNIQUE,
      reviewer_id TEXT NOT NULL, revoked_at TEXT NOT NULL, reason TEXT NOT NULL,
      signature_b64 TEXT NOT NULL, public_key_fingerprint TEXT NOT NULL,
      FOREIGN KEY(release_id) REFERENCES paper_release_evidence(release_id)
    );
    """)


def _validate_artifacts(evidence: dict, evidence_root: str | Path) -> list[dict]:
    root = Path(evidence_root).resolve(strict=True)
    artifacts = evidence.get("artifacts")
    if not isinstance(artifacts, list):
        raise ValueError("artifacts must be a list")
    by_name = {}
    checked = []
    for item in artifacts:
        if not isinstance(item, dict):
            raise ValueError("artifact entries must be objects")
        name, relative, expected = item.get("name"), item.get("relative_path"), item.get("sha256")
        if not isinstance(name, str) or not name.strip() or not isinstance(relative, str) or not relative:
            raise ValueError("artifact name and relative_path are required")
        if name in by_name:
            raise ValueError("duplicate release artifact name")
        if Path(relative).is_absolute():
            raise ValueError("release artifact path must be relative")
        path = (root / relative).resolve(strict=True)
        if root not in path.parents or not path.is_file():
            raise ValueError("release artifact must be a regular file inside evidence root")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest != expected:
            raise ValueError(f"release artifact hash mismatch: {name}")
        by_name[name] = True
        checked.append({"name": name, "relative_path": relative,
                        "sha256": digest, "bytes": path.stat().st_size})
    missing = sorted(set(REQUIRED_ARTIFACTS) - set(by_name))
    if missing:
        raise ValueError("missing paper-release artifacts: " + ", ".join(missing))
    return sorted(checked, key=lambda row: row["name"])


def validate_release_evidence(evidence: dict, *, evidence_root: str | Path) -> dict:
    if not isinstance(evidence, dict) or evidence.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("unsupported paper-release evidence schema")
    required = ("source_commit", "configuration_hash", "calibration_evidence_id",
                "calibration_evidence_hash", "submitted_by", "expires_at", "artifacts")
    missing = [field for field in required if evidence.get(field) is None]
    if missing:
        raise ValueError("missing paper-release fields: " + ", ".join(missing))
    for field in ("source_commit", "configuration_hash", "calibration_evidence_hash"):
        value = evidence[field]
        if not isinstance(value, str) or len(value) not in (40, 64):
            raise ValueError(f"{field} must be a full SHA-1/SHA-256 digest")
        try:
            int(value, 16)
        except ValueError as exc:
            raise ValueError(f"{field} must be hexadecimal") from exc
    if not isinstance(evidence["calibration_evidence_id"], str) or not evidence["calibration_evidence_id"].strip():
        raise ValueError("calibration_evidence_id is required")
    if not isinstance(evidence["submitted_by"], str) or not evidence["submitted_by"].strip():
        raise ValueError("submitted_by is required")
    if _utc(evidence["expires_at"], "expires_at") <= datetime.now(timezone.utc):
        raise ValueError("paper-release evidence has expired")
    checked = _validate_artifacts(evidence, evidence_root)
    normalized = dict(evidence)
    normalized["artifacts"] = checked
    return {"evidence": normalized, "evidence_hash": _hash(normalized)}


def register_release_evidence(conn, *, evidence: dict, evidence_root: str | Path) -> dict:
    initialize(conn)
    checked = validate_release_evidence(evidence, evidence_root=evidence_root)
    release_id = "PAPER-RELEASE-" + uuid.uuid4().hex.upper()
    submitted_at = datetime.now(timezone.utc).isoformat()
    conn.execute("INSERT INTO paper_release_evidence VALUES(?,?,?,?,?)", (
        release_id, _canonical(checked["evidence"]), checked["evidence_hash"],
        evidence["submitted_by"].strip(), submitted_at,
    ))
    return {"release_id": release_id, "release_hash": checked["evidence_hash"],
            "status": "PENDING_INDEPENDENT_REVIEW", "new_entries_allowed": False,
            "live_orders_enabled": False}


def approve_release(conn, *, release_id: str, reviewer_id: str,
                    approved_at: str, expires_at: str, signature_b64: str) -> dict:
    initialize(conn)
    row = conn.execute("SELECT * FROM paper_release_evidence WHERE release_id=?", (release_id,)).fetchone()
    if row is None:
        raise KeyError(release_id)
    if not reviewer_id or reviewer_id.strip() == row["submitted_by"]:
        raise ValueError("independent paper-release reviewer must differ from submitter")
    evidence = json.loads(row["evidence_json"])
    approved, expires = _utc(approved_at, "approved_at"), _utc(expires_at, "expires_at")
    if approved > datetime.now(timezone.utc) or expires <= approved or expires <= datetime.now(timezone.utc):
        raise ValueError("paper-release approval timestamps are invalid")
    if expires > _utc(evidence["expires_at"], "evidence.expires_at"):
        raise ValueError("approval expiry exceeds evidence expiry")
    valid, fingerprint = _verify(reviewer_id, approval_message(
        release_hash=row["evidence_hash"], reviewer_id=reviewer_id,
        approved_at=approved_at, expires_at=expires_at,
    ), signature_b64)
    if not valid:
        raise ValueError(f"paper-release approval rejected: {fingerprint}")
    if conn.execute("SELECT 1 FROM paper_release_approvals WHERE release_id=?", (release_id,)).fetchone():
        raise ValueError("paper-release approval is immutable")
    if conn.execute("SELECT 1 FROM paper_release_revocations WHERE release_id=?", (release_id,)).fetchone():
        raise ValueError("revoked paper-release evidence cannot be approved")
    conn.execute("INSERT INTO paper_release_approvals VALUES(?,?,?,?,?,?,?)", (
        str(uuid.uuid4()), release_id, reviewer_id, approved_at, expires_at,
        signature_b64, fingerprint,
    ))
    return {"release_id": release_id, "status": "APPROVED",
            "reviewer_id": reviewer_id, "new_entries_allowed": False,
            "live_orders_enabled": False}


def revoke_release(conn, *, release_id: str, reviewer_id: str, revoked_at: str,
                   reason: str, signature_b64: str) -> dict:
    initialize(conn)
    if conn.execute("SELECT 1 FROM paper_release_evidence WHERE release_id=?", (release_id,)).fetchone() is None:
        raise KeyError(release_id)
    if conn.execute("SELECT 1 FROM paper_release_revocations WHERE release_id=?", (release_id,)).fetchone():
        raise ValueError("paper-release revocation is immutable")
    release_row = conn.execute("SELECT submitted_by FROM paper_release_evidence WHERE release_id=?", (release_id,)).fetchone()
    if release_row is None:
        raise KeyError(release_id)
    if not reviewer_id or reviewer_id.strip() == release_row["submitted_by"]:
        raise ValueError("independent paper-release reviewer must differ from submitter")
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("revocation reason is required")
    _utc(revoked_at, "revoked_at")
    valid, fingerprint = _verify(reviewer_id, revocation_message(
        release_id=release_id, reviewer_id=reviewer_id,
        revoked_at=revoked_at, reason=reason.strip(),
    ), signature_b64)
    if not valid:
        raise ValueError(f"paper-release revocation rejected: {fingerprint}")
    conn.execute("INSERT INTO paper_release_revocations VALUES(?,?,?,?,?,?,?)", (
        str(uuid.uuid4()), release_id, reviewer_id, revoked_at,
        reason.strip(), signature_b64, fingerprint,
    ))
    return {"release_id": release_id, "status": "REVOKED", "new_entries_allowed": False,
            "live_orders_enabled": False}


def get_active_paper_release(conn, *, evidence_root: str | Path | None,
                             calibration_evidence: dict,
                             now: datetime | None = None) -> dict:
    initialize(conn)
    row = conn.execute("""
      SELECT e.*,a.reviewer_id,a.approved_at,a.expires_at,a.signature_b64,
             a.public_key_fingerprint
      FROM paper_release_evidence e
      JOIN paper_release_approvals a ON a.release_id=e.release_id
      ORDER BY a.approved_at DESC LIMIT 1
    """).fetchone()
    if row is None:
        return {"status": "NOT_APPROVED", "valid": False, "reason": "NO_SIGNED_PAPER_RELEASE"}
    try:
        rev = conn.execute("SELECT * FROM paper_release_revocations WHERE release_id=?", (row["release_id"],)).fetchone()
        if rev:
            valid, fingerprint = _verify(rev["reviewer_id"], revocation_message(
                release_id=row["release_id"], reviewer_id=rev["reviewer_id"],
                revoked_at=rev["revoked_at"], reason=rev["reason"],
            ), rev["signature_b64"])
            if not valid or fingerprint != rev["public_key_fingerprint"]:
                raise ValueError("paper-release revocation signature invalid")
            return {"status": "REVOKED", "valid": False, "reason": "PAPER_RELEASE_REVOKED"}
        evidence = json.loads(row["evidence_json"])
        if _hash(evidence) != row["evidence_hash"]:
            raise ValueError("stored paper-release evidence hash mismatch")
        if not evidence_root:
            raise ValueError("paper-release evidence root is not configured")
        _validate_artifacts(evidence, evidence_root)
        current = datetime.now(timezone.utc) if now is None else require_aware(now, field="now").astimezone(timezone.utc)
        if current >= _utc(row["expires_at"], "approval.expires_at") or current >= _utc(evidence["expires_at"], "evidence.expires_at"):
            raise ValueError("paper-release approval expired")
        valid, fingerprint = _verify(row["reviewer_id"], approval_message(
            release_hash=row["evidence_hash"], reviewer_id=row["reviewer_id"],
            approved_at=row["approved_at"], expires_at=row["expires_at"],
        ), row["signature_b64"])
        if not valid or fingerprint != row["public_key_fingerprint"]:
            raise ValueError("paper-release approval signature invalid")
        if (calibration_evidence.get("valid") is not True
                or evidence.get("calibration_evidence_id") != calibration_evidence.get("evidence_id")
                or evidence.get("calibration_evidence_hash") != calibration_evidence.get("evidence_hash")):
            raise ValueError("paper-release package does not bind the active calibration evidence")
    except Exception as exc:
        return {"status": "REQUIRES_REVIEW", "valid": False,
                "reason": f"PAPER_RELEASE_INVALID:{type(exc).__name__}"}
    return {"status": "APPROVED", "valid": True, "release_id": row["release_id"],
            "release_hash": row["evidence_hash"], "reviewer_id": row["reviewer_id"],
            "expires_at": row["expires_at"], "new_entries_allowed": True,
            "live_orders_enabled": False}
