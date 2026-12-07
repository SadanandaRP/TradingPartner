"""Versioned, conservative slippage assumptions; calibration requires independent approval."""
from __future__ import annotations
from decimal import Decimal
import hashlib,json

def create_model(*, version, spread_multiplier, volatility_multiplier, impact_multiplier,
                 calibration_dataset_hash, reviewer, approved=False):
    values=[Decimal(str(spread_multiplier)),Decimal(str(volatility_multiplier)),Decimal(str(impact_multiplier))]
    if any(v<1 for v in values): raise ValueError("Conservative multipliers must be >= 1")
    if not version or not calibration_dataset_hash or not reviewer:
        raise ValueError("Version, dataset hash and reviewer are mandatory")
    payload={"version":version,"spread_multiplier":str(values[0]),
      "volatility_multiplier":str(values[1]),"impact_multiplier":str(values[2]),
      "dataset_hash":calibration_dataset_hash,"reviewer":reviewer,"approved":bool(approved)}
    payload["model_hash"]=hashlib.sha256(json.dumps(payload,sort_keys=True).encode()).hexdigest()
    payload["usable_for_release"]=False
    return payload
