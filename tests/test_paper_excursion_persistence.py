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
        strategy_managed=False,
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
    exit_snapshot = _mock_verified_exit(monkeypatch, "NSE:AAA-EQ", "LONG", "102.00", "102.05", "102.02")
    result = close_position(opened["position_id"], "102.00", "102.05", "TEST_EXIT", quote_snapshot=exit_snapshot)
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


def _mock_verified_exit(monkeypatch, symbol, side, bid, ask, ltp):
    import time
    import services.paper_broker as broker
    import services.quote_snapshot_store as store
    now = time.time()
    quote = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
        "bid": str(bid), "ask": str(ask), "ltp": str(ltp), "volume": 10000,
        "last_trade_timestamp": int(now), "received_at": now,
    }
    depth = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DEPTH_SOCKET",
        "valid": True, "bid": str(bid), "ask": str(ask), "received_at": now,
        "bids": [{"price": str(bid), "size": 100000}],
        "asks": [{"price": str(ask), "size": 100000}],
    }
    monkeypatch.setattr(store, "read_quotes",
        lambda requested, max_age_seconds=15: {symbol: quote})
    monkeypatch.setattr(store, "read_depths",
        lambda requested, max_age_seconds=15: {symbol: depth})
    monkeypatch.setattr(broker, "_validate_exit_snapshot",
        lambda position, bid_d, ask_d, quote_snapshot, **kwargs: {
            "valid": True, "executable_price": str(bid_d if side == "LONG" else ask_d),
        })
    return {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
        "quote_source": "FYERS_QUOTE_SNAPSHOT_STORE",
        "upstream_source": "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT",
        "bid": str(bid), "ask": str(ask), "ltp": str(ltp),
        "l1_bid": str(bid), "l1_ask": str(ask),
        "response_received_at": now, "quote_received_at": now, "received_at": now,
        "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
        "depth_snapshot_received_at": now, "snapshot_received_at": now,
        "bid_levels": [{"price": str(bid), "size": 100000}],
        "ask_levels": [{"price": str(ask), "size": 100000}],
    }
