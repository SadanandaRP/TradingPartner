"""Regression tests for low-quota 26-symbol scanner history bootstrap."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import services.fyers_history as history
from services import fyers_data_socket as socket

IST = ZoneInfo("Asia/Kolkata")


def _complete_twenty_session_history():
    today = datetime(2026, 12, 8, tzinfo=IST).date()
    rows = []
    # 20 distinct prior sessions, each containing 75 aligned regular-session
    # 5-minute bars (09:15 through 15:25). Values are synthetic and test-only.
    for day_offset in range(1, 21):
        session = today - timedelta(days=day_offset)
        start = int(datetime(session.year, session.month, session.day,
                             9, 15, tzinfo=IST).timestamp())
        for bar in range(75):
            stamp = start + bar * 300
            rows.append({
                "timestamp": stamp,
                "open": "100", "high": "102", "low": "99",
                "close": "101", "volume": "1000",
            })
    return rows


def _disconnected_socket(monkeypatch):
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False,
        "recovery_required": False,
        "reconnect_gap_detected": False,
    })


def test_23_day_scanner_bootstrap_uses_one_rest_request_when_20_sessions_complete(monkeypatch):
    calls = []
    rows = _complete_twenty_session_history()

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days, kwargs.get("end_date")))
        return rows

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 23,
        now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
    )

    assert len(calls) == 1
    assert calls[0][1:3] == ("5", 23)
    assert len(result) == 20 * 75
    assert len({datetime.fromtimestamp(x["timestamp"], IST).date() for x in result}) == 20


def test_23_day_scanner_bootstrap_falls_back_to_windows_when_broad_response_is_short(monkeypatch):
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((days, kwargs.get("end_date")))
        # Simulate a provider response capped below the 20-session requirement.
        return []

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 23,
        now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
    )

    assert result == []
    assert [days for days, _ in calls] == [23, 8, 8, 7]
    # Fallback ranges remain contiguous and non-overlapping.
    for (_, newer_end), (older_days, older_end) in zip(calls[1:], calls[2:]):
        assert older_end < newer_end
        assert older_days in (7, 8)


def test_non_scanner_short_history_keeps_existing_window_behavior(monkeypatch):
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append(days)
        return []

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)

    history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 16,
        now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
    )

    assert calls == [8, 8]


def test_full_26_symbol_bootstrap_uses_at_most_26_history_requests(monkeypatch):
    calls = []
    rows = _complete_twenty_session_history()

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append(symbol)
        return rows

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)

    for index in range(26):
        result = history.fetch_strategy_history(
            f"NSE:STOCK{index:02d}-EQ", "5", 23,
            now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
        )
        assert len(result) == 20 * 75

    assert len(calls) == 26
    assert len(set(calls)) == 26
