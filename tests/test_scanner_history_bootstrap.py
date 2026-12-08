"""Regression tests for bounded, scanner-wide FYERS history waiting."""
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
import services.fyers_history as history
from services import fyers_data_socket as socket
from services.market_data import MarketDataUnavailable

IST = ZoneInfo("Asia/Kolkata")


def _disconnected_socket(monkeypatch):
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": False,
        "recovery_required": False,
        "reconnect_gap_detected": False,
    })


def test_23_day_scanner_bootstrap_uses_three_bounded_non_overlapping_windows(monkeypatch):
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((days, kwargs["end_date"], kwargs["budget_wait_seconds"]))
        return []

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 23,
        now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
    )

    assert result == []
    assert [call[0] for call in calls] == [8, 8, 7]
    assert calls[1][1] < calls[0][1]
    assert calls[2][1] < calls[1][1]
    assert all(call[2] == 1.5 for call in calls)


def test_scanner_history_windows_share_one_deadline_instead_of_resetting_wait(monkeypatch):
    calls = []
    clock_values = iter([0.0, 80.0, 140.0])
    monkeypatch.setattr(history, "time", SimpleNamespace(monotonic=lambda: next(clock_values)))

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append(kwargs["budget_wait_seconds"])
        return []

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)

    history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 23,
        now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
        budget_wait_seconds=65.0,
        wait_deadline_monotonic=150.0,
    )

    assert calls == [65.0, 65.0, 10.0]
    assert sum(calls) <= 150.0


def test_scanner_history_stops_before_starting_another_window_after_deadline(monkeypatch):
    calls = []
    clock_values = iter([0.0, 151.0])
    monkeypatch.setattr(history, "time", SimpleNamespace(monotonic=lambda: next(clock_values)))
    monkeypatch.setattr(history, "fetch_history",
                        lambda *args, **kwargs: calls.append(kwargs) or [])
    _disconnected_socket(monkeypatch)

    with pytest.raises(MarketDataUnavailable, match="Scanner-wide history wait deadline exhausted"):
        history.fetch_strategy_history(
            "NSE:RELIANCE-EQ", "5", 23,
            now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
            budget_wait_seconds=65.0,
            wait_deadline_monotonic=150.0,
        )

    assert len(calls) == 1


def test_16_day_history_retains_two_window_behavior_without_scanner_deadline(monkeypatch):
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((days, kwargs["budget_wait_seconds"]))
        return []

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)

    history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 16,
        now=datetime(2026, 12, 8, 10, 0, tzinfo=IST),
    )

    assert calls == [(8, 1.5), (8, 1.5)]
