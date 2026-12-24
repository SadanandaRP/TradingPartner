import pytest
import json
from decimal import Decimal
from types import SimpleNamespace

import core.database as database
from core.database import initialize_database
from services.paper_broker import close_position, open_position


@pytest.fixture(autouse=True)
def _guardian_ready(monkeypatch):
    import services.paper_guardian_worker as worker
    monkeypatch.setattr(worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})


def test_paper_close_persists_excursion_metrics_and_net_realised_r(tmp_path, monkeypatch):
    monkeypatch.setattr(database, "settings",
                        SimpleNamespace(database_path=str(tmp_path / "excursion.db")))
    initialize_database()
    opened = open_position(
        "NSE:AAA-EQ", "LONG", 10, "100.00", "100.05", "98.00", "106.00", tick_size="0.05",
        strategy_managed=True,
    )
    state = {
        "mfe_r": "3.5", "mae_r": "-0.8", "last_r": "1.0",
        "last_r_bucket": "1_TO_2R",
        "time_in_r_buckets": {"0_TO_1R": 30.0, "1_TO_2R": 60.0},
        "last_excursion_at": "2026-12-08T09:30:00+00:00",
    }
    with database.connect() as db:
        db.execute("UPDATE positions SET mfe_r=?,mae_r=?,excursion_json=? WHERE position_id=?",
                   ("3.5", "-0.8", json.dumps(state), opened["position_id"]))
    result = close_position(opened["position_id"], "102.00", "102.05", "TEST_EXIT")
    with database.connect() as db:
        row = dict(db.execute("SELECT * FROM positions WHERE position_id=?",
                              (opened["position_id"],)).fetchone())
    assert Decimal(row["mfe_r"]) == Decimal("3.5")
    assert Decimal(row["mae_r"]) == Decimal("-0.8")
    assert Decimal(row["realised_r"]) == Decimal(row["net_pnl"]) / Decimal("20.5")
    assert Decimal(row["profit_given_back_r"]) == Decimal("3.5") - max(
        Decimal("0"), Decimal(row["realised_r"])
    )
    assert result["excursion_metrics"]["time_in_r_buckets"]["1_TO_2R"] == 60.0
