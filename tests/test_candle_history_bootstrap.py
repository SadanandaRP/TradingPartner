"""Tests for the bounded, quota-aware initial candle-history bootstrap."""
from datetime import date, timedelta

from services.candle_history_bootstrap import _fetch_5m_windows
from services.market_data import WATCHLIST


def test_startup_5m_history_uses_three_contiguous_bounded_windows():
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days, kwargs["end_date"]))
        return [{
            "timestamp": int(kwargs["end_date"].strftime("%Y%m%d")),
            "open": "100", "high": "102", "low": "99", "close": "101", "volume": "100",
        }]

    end = date(2026, 12, 10)
    rows = _fetch_5m_windows("NSE:RELIANCE-EQ", end, fetch=fake_fetch)

    assert [call[2] for call in calls] == [8, 8, 4]
    assert calls[0][3] == end
    assert calls[1][3] == calls[0][3] - timedelta(days=17)
    assert calls[2][3] == calls[1][3] - timedelta(days=17)
    assert len(rows) == 3


def test_startup_5m_history_rejects_empty_window():
    def fake_fetch(symbol, resolution, days, **kwargs):
        return []

    import pytest
    with pytest.raises(RuntimeError, match="empty 5m history window"):
        _fetch_5m_windows("NSE:RELIANCE-EQ", date(2026, 12, 10), fetch=fake_fetch)


def test_startup_bootstrap_covers_all_52_socket_symbols():
    from services.candle_history_bootstrap import _SYMBOLS
    from services.fyers_data_socket import _INDEX_SYMBOLS

    assert set(_SYMBOLS) == set(WATCHLIST.values()) | set(_INDEX_SYMBOLS)



def test_startup_1m_history_accepts_one_valid_session_without_redundant_retry(monkeypatch):
    from services import fyers_data_socket
    from services import fyers_history
    from services.candle_history_bootstrap import _load_timeframe

    end = date(2026, 12, 11)
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days))
        return [{
            "timestamp": 1_797_057_300,
            "open": "100", "high": "101", "low": "99",
            "close": "100.5", "volume": "10",
        }]

    monkeypatch.setattr(fyers_history, "fetch_history", fake_fetch)
    monkeypatch.setattr(
        fyers_data_socket, "history_bootstrap_snapshot",
        lambda symbol, minutes: {
            "completed_candles": 375,
            "sessions_covered": 1,
            "session_dates": [end.isoformat()],
        },
    )

    loaded = _load_timeframe("NSE:RELIANCE-EQ", "1", end)

    assert loaded == 375
    assert calls == [("NSE:RELIANCE-EQ", "1", 2)]
