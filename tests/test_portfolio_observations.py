from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from services import portfolio_observations as observations
from services.market_data import MarketDataUnavailable


def test_active_5m_volume_uses_canonical_candle_store_without_history_rest(monkeypatch):
    from services import candle_store

    now = datetime(2026, 12, 7, 10, 7, tzinfo=ZoneInfo("Asia/Kolkata"))
    bar_start = int(datetime(2026, 12, 7, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    one_rows = [{
        "timestamp": bar_start + offset * 60, "complete": True,
        "source": "FYERS_SOCKET_1M",
        "store_ingest_source": "FYERS_SOCKET_CANDLE_BUILDER",
        "feed_generation": 7,
    } for offset in range(5)]
    five_row = {
        "timestamp": bar_start, "volume": 12500, "ticks": 3,
        "complete": True, "source": "LOCAL_1M_AGGREGATION",
        "store_ingest_source": "FYERS_SOCKET_CANDLE_BUILDER",
        "constituent_count": 5, "expected_constituent_count": 5,
        "all_constituents_socket_observed": True,
        "volume_baseline_valid": True, "volume_integrity_invalidated": False,
        "feed_generation": 7,
    }
    monkeypatch.setattr(candle_store, "read_bundle", lambda *args, **kwargs: {
        "store_status": "RUNNING", "store_worker_alive": True,
        "overflow_latched": False, "store_last_error": None,
        "store_queue_depth": 0, "active_feed_generation": 7,
        "1m": one_rows, "5m": [five_row],
    })

    result = observations.current_5m_bar_observation("NSE:RELIANCE-EQ", now=now)

    assert result["bar_start"] == bar_start + 300
    assert Decimal(result["volume"]) == Decimal("12500")
    assert result["source"] == "CANDLE_STORE_COMPLETED_5M"


def test_active_5m_volume_fails_closed_when_candle_store_is_unavailable(monkeypatch):
    from services import candle_store

    now = datetime(2026, 12, 7, 10, 7, tzinfo=ZoneInfo("Asia/Kolkata"))
    monkeypatch.setattr(candle_store, "read_bundle", lambda *args, **kwargs: {
        "store_status": "STOPPED", "store_worker_alive": False,
        "overflow_latched": False, "store_last_error": None,
        "store_queue_depth": 0, "active_feed_generation": 0,
        "1m": [], "5m": [],
    })

    with pytest.raises(MarketDataUnavailable, match="CANDLE_STORE_NOT_RUNNING_FOR_PARTICIPATION"):
        observations.current_5m_bar_observation("NSE:RELIANCE-EQ", now=now)
