"""Market-data quality scoring with hard failures that a score cannot override."""
from __future__ import annotations
from enum import Enum
from decimal import Decimal

class DataQualityStatus(str,Enum):
    VALID="VALID"; DEGRADED="DEGRADED"; STALE="STALE"; INVALID="INVALID"; RECOVERY_REQUIRED="RECOVERY_REQUIRED"

def assess_quality(*, age_seconds, max_age_seconds=5, missing=0, duplicates=0,
                   out_of_order=0, timestamp_consistent=True, spread_valid=True,
                   volume_valid=True, instrument_valid=True, candles_complete=True, candles_required=True,
                   recovery_required=False) -> dict:
    if recovery_required:
        return {"status":DataQualityStatus.RECOVERY_REQUIRED.value,"score":0,"entries_allowed":False,"reasons":["recovery_required"]}
    hard={"timestamp_consistent":timestamp_consistent,"spread_valid":spread_valid,
          "volume_valid":volume_valid,"instrument_valid":instrument_valid}
    if candles_required:hard["candles_complete"]=candles_complete
    failed=[k for k,v in hard.items() if not v]
    if failed: return {"status":DataQualityStatus.INVALID.value,"score":0,"entries_allowed":False,"reasons":failed}
    if age_seconds is None or age_seconds<0 or age_seconds>max_age_seconds:
        return {"status":DataQualityStatus.STALE.value,"score":0,"entries_allowed":False,"reasons":["stale_or_missing_feed"]}
    penalties=min(100,missing*5+duplicates*3+out_of_order*5)
    score=100-penalties
    status=DataQualityStatus.VALID if score==100 else DataQualityStatus.DEGRADED
    return {"status":status.value,"score":score,"entries_allowed":status is DataQualityStatus.VALID,
            "reasons":[] if score==100 else ["observation_integrity_penalty"]}
