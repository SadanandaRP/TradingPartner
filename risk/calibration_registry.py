"""Signed, append-only calibration evidence registry.

The application trusts only Ed25519 approvals from public keys explicitly
configured by the operator. Private reviewer keys must remain offline.
Registration and approval are separate actions; neither creates market data.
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
MIN_ALIGNED_SESSIONS = 1600
MIN_WALK_FORWARD_FOLDS = 5
REQUIRED_DIAGNOSTICS = (
    "volatility", "correlation", "exceedance", "conditional_coverage",
    "tail_loss", "walk_forward", "holdout",
)


def _utc(value: str, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} is required")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field} must include a timezone")
    return parsed.astimezone(timezone.utc)


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def canonical_hash(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def initialize(conn) -> None:
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS risk_calibration_evidence (
      evidence_id TEXT PRIMARY KEY, schema_version INTEGER NOT NULL,
      evidence_json TEXT NOT NULL, evidence_hash TEXT NOT NULL,
      submitted_by TEXT NOT NULL, submitted_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS risk_calibration_approvals (
      approval_id TEXT PRIMARY KEY, evidence_id TEXT NOT NULL UNIQUE,
      reviewer_id TEXT NOT NULL, approved_at TEXT NOT NULL,
      expires_at TEXT NOT NULL, signature_b64 TEXT NOT NULL,
      public_key_fingerprint TEXT NOT NULL,
      FOREIGN KEY(evidence_id) REFERENCES risk_calibration_evidence(evidence_id)
    );
    CREATE TABLE IF NOT EXISTS risk_calibration_revocations (
      revocation_id TEXT PRIMARY KEY, evidence_id TEXT NOT NULL,
      revoked_by TEXT NOT NULL, revoked_at TEXT NOT NULL, reason TEXT NOT NULL,
      signature_b64 TEXT, public_key_fingerprint TEXT,
      FOREIGN KEY(evidence_id) REFERENCES risk_calibration_evidence(evidence_id)
    );
    """)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(risk_calibration_revocations)")}
    if "signature_b64" not in columns:
        conn.execute("ALTER TABLE risk_calibration_revocations ADD COLUMN signature_b64 TEXT")
    if "public_key_fingerprint" not in columns:
        conn.execute("ALTER TABLE risk_calibration_revocations ADD COLUMN public_key_fingerprint TEXT")


def _reviewer_keys() -> dict[str, bytes]:
    raw = os.environ.get("RISK_EVIDENCE_REVIEWER_PUBLIC_KEYS_JSON", "")
    if not raw:
        return {}
    try:
        encoded = json.loads(raw)
        if not isinstance(encoded, dict):
            return {}
        return {str(k): base64.b64decode(v, validate=True) for k, v in encoded.items()
                if isinstance(k, str) and isinstance(v, str)}
    except Exception:
        return {}


def _verify_signature(reviewer_id: str, message: bytes, signature_b64: str) -> tuple[bool, str]:
    key_bytes = _reviewer_keys().get(reviewer_id)
    if not key_bytes or len(key_bytes) != 32:
        return False, "REVIEWER_PUBLIC_KEY_NOT_CONFIGURED"
    try:
        Ed25519PublicKey.from_public_bytes(key_bytes).verify(
            base64.b64decode(signature_b64, validate=True), message
        )
    except (InvalidSignature, ValueError, TypeError):
        return False, "INVALID_REVIEWER_SIGNATURE"
    return True, hashlib.sha256(key_bytes).hexdigest()


def approval_message(*, evidence_hash: str, reviewer_id: str,
                     approved_at: str, expires_at: str) -> bytes:
    return canonical_json({
        "purpose": "TRADINGPARTNER_RISK_CALIBRATION_APPROVAL_V1",
        "evidence_hash": evidence_hash,
        "reviewer_id": reviewer_id,
        "approved_at": approved_at,
        "expires_at": expires_at,
    }).encode("utf-8")


def revocation_message(*, evidence_id: str, reviewer_id: str,
                       revoked_at: str, reason: str) -> bytes:
    return canonical_json({
        "purpose": "TRADINGPARTNER_RISK_CALIBRATION_REVOCATION_V1",
        "evidence_id": evidence_id,
        "reviewer_id": reviewer_id,
        "revoked_at": revoked_at,
        "reason": reason,
    }).encode("utf-8")


def _validate_manifest(evidence: dict, evidence_root: str | Path) -> list[dict]:
    manifest = evidence.get("dataset_manifest")
    if not isinstance(manifest, list) or not manifest:
        raise ValueError("dataset_manifest must contain hashed dataset files")
    root = Path(evidence_root).resolve(strict=True)
    checked = []
    seen = set()
    for item in manifest:
        if not isinstance(item, dict):
            raise ValueError("dataset_manifest entries must be objects")
        rel = item.get("relative_path")
        expected = item.get("sha256")
        if not isinstance(rel, str) or not rel or Path(rel).is_absolute():
            raise ValueError("dataset paths must be non-empty relative paths")
        if rel in seen:
            raise ValueError("duplicate dataset manifest path")
        seen.add(rel)
        candidate = (root / rel).resolve(strict=False)
        if root not in candidate.parents:
            raise ValueError("dataset file is outside evidence root")
        if not candidate.is_file():
            raise ValueError("dataset file does not exist or is not a regular file")
        digest = hashlib.sha256(candidate.read_bytes()).hexdigest()
        if digest != expected:
            raise ValueError(f"dataset hash mismatch: {rel}")
        checked.append({"relative_path": rel, "sha256": digest,
                        "bytes": candidate.stat().st_size})
    return checked




def _validate_report_artifact(evidence: dict, evidence_root: str | Path) -> dict:
    """Hash and recompute FHS outputs from the immutable validation report.

    A caller-supplied PASS flag or precomputed VaR number is never treated as
    proof. The report must carry the actual standardized residual and holdout
    arrays so the application can reproduce the registered tail metrics.
    """
    root = Path(evidence_root).resolve(strict=True)
    relative = evidence.get("validation_report_path")
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute():
        raise ValueError("validation_report_path must be a relative path")
    report_path = (root / relative).resolve(strict=True)
    if root not in report_path.parents or not report_path.is_file():
        raise ValueError("validation report must be a regular file inside evidence root")
    raw = report_path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if digest != evidence.get("validation_report_hash"):
        raise ValueError("validation report hash mismatch")
    try:
        report = json.loads(raw.decode("utf-8"))
    except Exception as exc:
        raise ValueError("validation report is not valid UTF-8 JSON") from exc
    if not isinstance(report, dict) or report.get("schema_version") != 1:
        raise ValueError("unsupported validation report schema")
    bindings = {
        "model_id": "model_id", "model_version": "model_version",
        "strategy_version": "strategy_version", "configuration_hash": "configuration_hash",
        "source_commit": "source_commit", "dataset_license_id": "dataset_license_id",
    }
    if any(report.get(field) != evidence.get(field) for field in bindings):
        raise ValueError("validation report identity does not match evidence package")
    residuals = report.get("standardized_residuals")
    holdout = report.get("holdout")
    if not isinstance(residuals, list) or not isinstance(holdout, dict):
        raise ValueError("validation report must contain residuals and holdout arrays")
    from risk.fhs_validation import fhs_tail_metrics, validate_fhs_holdout
    metrics = fhs_tail_metrics(
        residuals,
        forecast_volatility_pct=report.get("forecast_volatility_pct"),
        confidence="0.99", es_confidence="0.975",
        minimum_observations=MIN_ALIGNED_SESSIONS,
    )
    diagnostics = validate_fhs_holdout(
        residuals,
        realized_returns_pct=holdout.get("realized_returns_pct", []),
        forecast_volatility_pct=holdout.get("forecast_volatility_pct", []),
        confidence="0.99",
        minimum_training_observations=MIN_ALIGNED_SESSIONS,
        minimum_holdout_observations=100,
    )
    return {"fhs_metrics": metrics, "holdout_diagnostics": diagnostics}


def validate_evidence(evidence: dict, *, evidence_root: str | Path) -> dict:
    if not isinstance(evidence, dict) or evidence.get("schema_version") != SCHEMA_VERSION:
        raise ValueError("unsupported or missing evidence schema_version")
    required = ("model_id", "model_version", "strategy_version", "configuration_hash",
                "source_commit", "dataset_license_id", "aligned_sessions",
                "walk_forward_folds", "diagnostics", "calibrated_at", "expires_at",
                "dataset_manifest", "validation_report_path", "validation_report_hash", "holdout_period",
                "fhs_metrics", "holdout_diagnostics")
    missing = [key for key in required if evidence.get(key) is None]
    if missing:
        raise ValueError("missing evidence fields: " + ", ".join(missing))
    if any(not isinstance(evidence[k], str) or not evidence[k].strip()
           for k in ("model_id", "model_version", "strategy_version", "configuration_hash",
                     "source_commit", "dataset_license_id", "validation_report_hash", "holdout_period")):
        raise ValueError("evidence identifiers and hashes must be non-empty strings")
    if len(evidence["configuration_hash"]) != 64 or len(evidence["validation_report_hash"]) != 64:
        raise ValueError("configuration_hash and validation_report_hash must be SHA-256 hex digests")
    if len(evidence["source_commit"]) not in (40, 64):
        raise ValueError("source_commit must be a full Git commit SHA")
    try:
        int(evidence["configuration_hash"], 16)
        int(evidence["validation_report_hash"], 16)
        int(evidence["source_commit"], 16)
    except ValueError as exc:
        raise ValueError("hash and commit fields must be hexadecimal") from exc
    sessions = evidence["aligned_sessions"]
    folds = evidence["walk_forward_folds"]
    if isinstance(sessions, bool) or not isinstance(sessions, int) or sessions < MIN_ALIGNED_SESSIONS:
        raise ValueError("at least 1600 aligned sessions are required")
    if isinstance(folds, bool) or not isinstance(folds, int) or folds < MIN_WALK_FORWARD_FOLDS:
        raise ValueError("at least 5 purged walk-forward folds are required")
    if evidence.get("licensed_dataset") is not True:
        raise ValueError("licensed_dataset must be explicitly attested true")
    diagnostics = evidence["diagnostics"]
    if not isinstance(diagnostics, dict) or any(diagnostics.get(k) is not True for k in REQUIRED_DIAGNOSTICS):
        raise ValueError("all required independent diagnostics must explicitly pass")
    calibrated = _utc(evidence["calibrated_at"], "calibrated_at")
    expires = _utc(evidence["expires_at"], "expires_at")
    now = datetime.now(timezone.utc)
    if calibrated > now or expires <= calibrated or expires <= now:
        raise ValueError("calibration timestamps are invalid or evidence has expired")
    checked_manifest = _validate_manifest(evidence, evidence_root)
    recomputed = _validate_report_artifact(evidence, evidence_root)
    fhs_metrics = recomputed["fhs_metrics"]
    holdout = recomputed["holdout_diagnostics"]
    if fhs_metrics.get("status") != "RESEARCH_ONLY":
        raise ValueError("validation report does not contain sufficient FHS training observations")
    if holdout.get("status") != "REQUIRES_REVIEW" or holdout.get("kupiec_95pct_pass") is not True:
        raise ValueError("validation report holdout coverage failed or requires further review")
    from services.portfolio_risk_engine import evaluate_fhs_risk_evidence
    risk_assessment = evaluate_fhs_risk_evidence(
        tail_metrics=fhs_metrics,
        holdout_diagnostics=holdout,
    )
    if risk_assessment.get("passed") is not True:
        raise ValueError("FHS metrics do not pass frozen Phase-1 risk limits and holdout coverage")
    normalized = dict(evidence)
    normalized["dataset_manifest"] = checked_manifest
    normalized["fhs_metrics"] = fhs_metrics
    normalized["holdout_diagnostics"] = holdout
    normalized["portfolio_risk_assessment"] = risk_assessment
    return {"evidence": normalized, "evidence_hash": canonical_hash(normalized)}


def register_evidence(conn, *, evidence: dict, submitted_by: str,
                       evidence_root: str | Path) -> dict:
    if not isinstance(submitted_by, str) or not submitted_by.strip():
        raise ValueError("submitted_by is required")
    checked = validate_evidence(evidence, evidence_root=evidence_root)
    initialize(conn)
    evidence_id = "RISK-" + uuid.uuid4().hex.upper()
    submitted_at = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO risk_calibration_evidence VALUES(?,?,?,?,?,?)",
        (evidence_id, SCHEMA_VERSION, canonical_json(checked["evidence"]),
         checked["evidence_hash"], submitted_by.strip(), submitted_at),
    )
    return {"evidence_id": evidence_id, "evidence_hash": checked["evidence_hash"],
            "status": "PENDING_INDEPENDENT_REVIEW", "submitted_at": submitted_at,
            "new_entries_allowed": False}


def approve_evidence(conn, *, evidence_id: str, reviewer_id: str,
                     approved_at: str, expires_at: str, signature_b64: str) -> dict:
    initialize(conn)
    row = conn.execute(
        "SELECT evidence_hash, submitted_by, evidence_json FROM risk_calibration_evidence WHERE evidence_id=?",
        (evidence_id,),
    ).fetchone()
    if row is None:
        raise KeyError(evidence_id)
    if not reviewer_id or reviewer_id.strip() == row["submitted_by"]:
        raise ValueError("independent reviewer must differ from evidence submitter")
    approved = _utc(approved_at, "approved_at")
    expires = _utc(expires_at, "expires_at")
    now = datetime.now(timezone.utc)
    evidence = json.loads(row["evidence_json"])
    evidence_expiry = _utc(evidence["expires_at"], "evidence.expires_at")
    if approved > now or expires <= approved or expires > evidence_expiry or expires <= now:
        raise ValueError("approval timestamps exceed or conflict with evidence validity")
    message = approval_message(evidence_hash=row["evidence_hash"], reviewer_id=reviewer_id,
                               approved_at=approved_at, expires_at=expires_at)
    valid, fingerprint = _verify_signature(reviewer_id, message, signature_b64)
    if not valid:
        raise ValueError(f"approval rejected: {fingerprint}")
    if conn.execute("SELECT 1 FROM risk_calibration_approvals WHERE evidence_id=?", (evidence_id,)).fetchone():
        raise ValueError("approval is immutable; revoke and submit a new evidence package")
    if conn.execute("SELECT 1 FROM risk_calibration_revocations WHERE evidence_id=?", (evidence_id,)).fetchone():
        raise ValueError("revoked evidence cannot be re-approved")
    conn.execute(
        "INSERT INTO risk_calibration_approvals VALUES(?,?,?,?,?,?,?)",
        (str(uuid.uuid4()), evidence_id, reviewer_id, approved_at, expires_at,
         signature_b64, fingerprint),
    )
    return {"evidence_id": evidence_id, "status": "APPROVED", "reviewer_id": reviewer_id,
            "public_key_fingerprint": fingerprint, "expires_at": expires_at,
            "new_entries_allowed": False}


def revoke_evidence(conn, *, evidence_id: str, revoked_by: str, reason: str,
                    revoked_at: str, signature_b64: str) -> dict:
    initialize(conn)
    if not revoked_by or not reason or not reason.strip():
        raise ValueError("revoked_by and a non-empty reason are required")
    if conn.execute("SELECT 1 FROM risk_calibration_revocations WHERE evidence_id=?", (evidence_id,)).fetchone():
        raise ValueError("evidence revocation is immutable and already exists")
    if conn.execute("SELECT 1 FROM risk_calibration_evidence WHERE evidence_id=?", (evidence_id,)).fetchone() is None:
        raise KeyError(evidence_id)
    _utc(revoked_at, "revoked_at")
    message = revocation_message(evidence_id=evidence_id, reviewer_id=revoked_by,
                                 revoked_at=revoked_at, reason=reason.strip())
    valid, fingerprint = _verify_signature(revoked_by, message, signature_b64)
    if not valid:
        raise ValueError(f"revocation rejected: {fingerprint}")
    conn.execute("""INSERT INTO risk_calibration_revocations
        (revocation_id,evidence_id,revoked_by,revoked_at,reason,signature_b64,public_key_fingerprint)
        VALUES(?,?,?,?,?,?,?)""",
        (str(uuid.uuid4()), evidence_id, revoked_by, revoked_at, reason.strip(),
         signature_b64, fingerprint))
    return {"evidence_id": evidence_id, "status": "REVOKED",
            "reviewer_key_fingerprint": fingerprint, "new_entries_allowed": False}


def get_active_evidence(conn, *, evidence_root: str | Path | None = None,
                        now: datetime | None = None) -> dict:
    initialize(conn)
    row = conn.execute("""
      SELECT e.*, a.reviewer_id, a.approved_at, a.expires_at, a.signature_b64,
             a.public_key_fingerprint
      FROM risk_calibration_evidence e
      JOIN risk_calibration_approvals a ON a.evidence_id=e.evidence_id
      ORDER BY a.approved_at DESC LIMIT 1
    """).fetchone()
    if row is None:
        return {"status": "INSUFFICIENT_DATA", "valid": False, "reason": "NO_APPROVED_CALIBRATION_EVIDENCE"}
    current = datetime.now(timezone.utc) if now is None else require_aware(now, field="now").astimezone(timezone.utc)
    try:
        revocations = conn.execute(
            "SELECT revoked_by,revoked_at,reason,signature_b64,public_key_fingerprint "
            "FROM risk_calibration_revocations WHERE evidence_id=? ORDER BY revoked_at",
            (row["evidence_id"],),
        ).fetchall()
        for revocation in revocations:
            _utc(revocation["revoked_at"], "revocation.revoked_at")
            rev_message = revocation_message(
                evidence_id=row["evidence_id"], reviewer_id=revocation["revoked_by"],
                revoked_at=revocation["revoked_at"], reason=revocation["reason"],
            )
            rev_valid, rev_fingerprint = _verify_signature(
                revocation["revoked_by"], rev_message, revocation["signature_b64"] or ""
            )
            if not rev_valid or rev_fingerprint != revocation["public_key_fingerprint"]:
                raise ValueError("revocation signature or trusted key invalid")
        if revocations:
            return {"status": "REVOKED", "valid": False, "reason": "CALIBRATION_EVIDENCE_REVOKED"}
        evidence = json.loads(row["evidence_json"])
        if row["schema_version"] != SCHEMA_VERSION or canonical_hash(evidence) != row["evidence_hash"]:
            raise ValueError("stored evidence hash mismatch")
        if current >= _utc(row["expires_at"], "approval.expires_at"):
            raise ValueError("approval expired")
        if current >= _utc(evidence["expires_at"], "evidence.expires_at"):
            raise ValueError("evidence expired")
        message = approval_message(evidence_hash=row["evidence_hash"], reviewer_id=row["reviewer_id"],
                                   approved_at=row["approved_at"], expires_at=row["expires_at"])
        valid, fingerprint = _verify_signature(row["reviewer_id"], message, row["signature_b64"])
        if not valid or fingerprint != row["public_key_fingerprint"]:
            raise ValueError("reviewer signature or trusted key invalid")
        if not evidence_root:
            raise ValueError("evidence root is not configured")
        _validate_manifest(evidence, evidence_root)
        recomputed = _validate_report_artifact(evidence, evidence_root)
        if (canonical_json(recomputed["fhs_metrics"]) != canonical_json(evidence.get("fhs_metrics"))
                or canonical_json(recomputed["holdout_diagnostics"]) != canonical_json(evidence.get("holdout_diagnostics"))):
            raise ValueError("stored FHS outputs do not match recomputed validation report")
    except Exception as exc:
        return {"status": "REQUIRES_REVIEW", "valid": False,
                "reason": f"CALIBRATION_EVIDENCE_INVALID:{type(exc).__name__}"}
    return {"status": "VALID", "valid": True, "evidence_id": row["evidence_id"],
            "evidence_hash": row["evidence_hash"], "reviewer_id": row["reviewer_id"],
            "expires_at": row["expires_at"], "model_id": evidence["model_id"],
            "model_version": evidence["model_version"], "aligned_sessions": evidence["aligned_sessions"],
            "portfolio_risk_assessment": evidence.get("portfolio_risk_assessment"),
            "exposure_increase_allowed": False}
