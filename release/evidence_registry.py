"""Immutable local release-evidence manifest validation. Does not approve live release."""
from __future__ import annotations
import hashlib, json
from pathlib import Path
from datetime import datetime,timezone

REQUIRED=("strategy_version.json","source_code_hash.json","configuration_hash.json",
"data_provenance.json","broker_permission_evidence.json","regulatory_compliance_evidence.json",
"walk_forward_report.json","holdout_report.json","execution_quality_report.json",
"risk_validation_report.json","chaos_test_report.json","backup_restore_report.json",
"independent_review.json","release_approval.json")
FIELDS=("test_date","software_version","configuration_hash","dataset_hash","test_environment",
"test_results","pass_fail","reviewer","evidence_location")

def validate_package(directory: str|Path) -> dict:
    root=Path(directory); findings=[]; hashes={}
    for name in REQUIRED:
        path=root/name
        if not path.is_file(): findings.append({"artifact":name,"status":"MISSING"}); continue
        try:
            payload=json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            findings.append({"artifact":name,"status":"INVALID_JSON"}); continue
        missing=[field for field in FIELDS if field not in payload]
        if missing: findings.append({"artifact":name,"status":"MISSING_FIELDS","fields":missing}); continue
        raw=path.read_bytes(); hashes[name]=hashlib.sha256(raw).hexdigest()
        findings.append({"artifact":name,"status":"PRESENT","sha256":hashes[name]})
    passed=all(x["status"]=="PRESENT" for x in findings)
    return {"status":"EVIDENCE_COMPLETE" if passed else "INCOMPLETE",
      "live_authorized":False,"artifacts":findings,
      "manifest_hash":hashlib.sha256(json.dumps(hashes,sort_keys=True).encode()).hexdigest() if passed else None,
      "validated_at":datetime.now(timezone.utc).isoformat(),
      "note":"Evidence completeness is not independent approval and never enables live orders."}
