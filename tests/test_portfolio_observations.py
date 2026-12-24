from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from services import portfolio_observations as observations
from services.market_data import MarketDataUnavailable


def test_active_5m_volume_uses_live_socket_observation_without_history_rest(monkeypatch):
    import services.fyers_data_socket as socket

    now = datetime(2026, 12, 7, 10, 7, tzinfo=ZoneInfo("Asia/Kolkata"))
    bar_start = int(datetime(2026, 12, 7, 10, 5, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "reconnect_gap_detected": False,
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [{
        "timestamp": bar_start, "volume": 12500, "ticks": 3,
        "volume_baseline_valid": True,
    }])

    result = observations.current_5m_bar_observation("NSE:RELIANCE-EQ", now=now)

    assert result["bar_start"] == bar_start
    assert Decimal(result["volume"]) == Decimal("12500")
    assert result["source"] == "FYERS_DATA_SOCKET_ACTIVE_5M_BAR"


def test_active_5m_volume_fails_closed_without_socket_evidence(monkeypatch):
    import services.fyers_data_socket as socket

    now = datetime(2026, 12, 7, 10, 7, tzinfo=ZoneInfo("Asia/Kolkata"))
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False, "recovery_required": True,
        "reconnect_gap_detected": False,
    })

    with pytest.raises(MarketDataUnavailable, match="LIVE_SOCKET_NOT_READY_FOR_ACTIVE_5M_VOLUME"):
        observations.current_5m_bar_observation("NSE:RELIANCE-EQ", now=now)
