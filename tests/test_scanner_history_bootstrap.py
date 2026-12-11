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
    # 23 requested sessions are covered by three bounded, non-overlapping
    # windows (8 + 8 + 7); do not issue a redundant fourth REST request.
    assert [call[0] for call in calls] == [8, 8, 7]
    assert calls[1][1] < calls[0][1]
    assert calls[2][1] < calls[1][1]
    assert all(call[2] == 1.5 for call in calls)


def test_scanner_history_windows_share_one_deadline_instead_of_resetting_wait(monkeypatch):
    calls = []
    clock_values = iter([0.0, 80.0, 140.0, 151.0])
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

    # Equity live-session tails are local-only; no REST repair is dispatched.
    assert calls == [(8, 1.5), (8, 1.5)]


@pytest.mark.parametrize("socket_state", [
    {"connected": False, "recovery_required": False, "reconnect_gap_detected": False},
    {"connected": True, "recovery_required": True, "reconnect_gap_detected": True},
])
def test_unavailable_or_recovering_equity_socket_does_not_refresh_provider_tail(monkeypatch, socket_state):
    from core.time_utils import normalize_epoch_seconds

    now = datetime(2026, 12, 8, 11, 6, tzinfo=IST)
    stale_ts = normalize_epoch_seconds(datetime(2026, 12, 8, 10, 45, tzinfo=IST).timestamp())
    fresh_ts = normalize_epoch_seconds(datetime(2026, 12, 8, 11, 0, tzinfo=IST).timestamp())
    stale = {"timestamp": stale_ts, "open": "100", "high": "101", "low": "99",
             "close": "100", "volume": "1000"}
    fresh = {"timestamp": fresh_ts, "open": "101", "high": "102", "low": "100",
             "close": "101", "volume": "1200"}
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append(days)
        return [stale] if days >= 7 else [fresh]

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    monkeypatch.setattr(socket, "snapshot", lambda: socket_state)
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [])

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 23, now=now,
    )

    assert calls == [8, 8, 7]
    assert all(row["timestamp"] != fresh_ts for row in result)
    assert result == []


def test_equity_provider_tail_is_not_promoted_to_live_data_when_socket_is_down(monkeypatch):
    from core.time_utils import normalize_epoch_seconds

    now = datetime(2026, 12, 8, 11, 6, tzinfo=IST)
    fresh_ts = normalize_epoch_seconds(datetime(2026, 12, 8, 11, 0, tzinfo=IST).timestamp())
    fresh = {"timestamp": fresh_ts, "open": "101", "high": "102", "low": "100",
             "close": "101", "volume": "1200"}
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append(days)
        return [fresh]

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [])

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 23, now=now,
    )

    assert all(row["timestamp"] != fresh_ts for row in result)
    assert calls == [8, 8, 7]



def test_equity_15m_provider_tail_is_not_used_as_live_session_fallback(monkeypatch):
    from core.time_utils import normalize_epoch_seconds

    now = datetime(2026, 12, 8, 11, 6, tzinfo=IST)
    provider_stamp = normalize_epoch_seconds(
        datetime(2026, 12, 8, 10, 45, tzinfo=IST).timestamp()
    )
    provider_row = {
        "timestamp": provider_stamp, "open": "101", "high": "102",
        "low": "100", "close": "101", "volume": "1200",
    }
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((resolution, days))
        return [provider_row]

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [])

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "15", 30, now=now,
    )

    assert result == []
    assert calls == [("15", 30)]


def test_fresh_provider_tail_does_not_hide_missing_0915_session_prefix(monkeypatch):
    """A recent last bar is not enough when the opening prefix is incomplete."""
    from datetime import timedelta

    now = datetime(2026, 12, 8, 9, 31, tzinfo=IST)

    def candle(hour, minute, close):
        stamp = int(datetime(2026, 12, 8, hour, minute, tzinfo=IST).timestamp())
        return {"timestamp": stamp, "open": str(close), "high": str(close + 1),
                "low": str(close - 1), "close": str(close), "volume": "1000"}

    incomplete = [candle(9, 20, 101), candle(9, 25, 102)]
    complete = [candle(9, 15, 100), candle(9, 20, 101), candle(9, 25, 102)]
    calls = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((days, kwargs.get("cache_ttl_seconds"), kwargs.get("use_cache", True)))
        return complete if days == 2 else incomplete

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [])

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 1, now=now, require_session_prefix=True,
    )

    assert calls == [(1, None, True), (2, 45.0, False)]
    assert [row["timestamp"] for row in result if datetime.fromtimestamp(
        row["timestamp"], IST
    ).date() == now.date()] == [row["timestamp"] for row in complete]



def test_preflight_can_force_one_history_dispatch_without_prefix_repair_retry(monkeypatch):
    now = datetime(2026, 12, 8, 9, 31, tzinfo=IST)

    def candle(minute, close):
        stamp = int(datetime(2026, 12, 8, 9, minute, tzinfo=IST).timestamp())
        return {"timestamp": stamp, "open": str(close), "high": str(close + 1),
                "low": str(close - 1), "close": str(close), "volume": "1000"}

    complete = [candle(15, 100), candle(20, 101), candle(25, 102)]
    calls = []
    monkeypatch.setattr(history, "_SESSION_PREFIX_DIAGNOSTICS", {})

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((days, kwargs.get("use_cache", True)))
        return complete

    monkeypatch.setattr(history, "fetch_history", fake_fetch)
    _disconnected_socket(monkeypatch)
    monkeypatch.setattr(socket, "candle_snapshot", lambda *args, **kwargs: [])

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 1, now=now,
        require_session_prefix=True, force_history_refresh=True,
        refresh_incomplete_prefix=False,
    )

    assert len(result) == 3
    assert calls == [(1, False)]
    diagnostic = history.session_prefix_diagnostics(now.date())
    assert diagnostic[0]["status"] == "VALID"



def test_equity_local_history_overlay_keeps_only_provider_opening_prefix(monkeypatch):
    from core.time_utils import normalize_epoch_seconds

    # Keep the local candle inside the 5m freshness gate so this test
    # exercises provider opening-prefix + validated local-bar overlay.
    now = datetime(2026, 12, 8, 9, 36, tzinfo=IST)
    def row(hour, minute, close):
        stamp = normalize_epoch_seconds(datetime(2026, 12, 8, hour, minute, tzinfo=IST).timestamp())
        return {"timestamp": stamp, "open": str(close), "high": str(close + 1),
                "low": str(close - 1), "close": str(close), "volume": "1000"}

    provider = [row(9, 15, 100), row(9, 20, 101), row(9, 25, 102),
                row(10, 0, 103), row(10, 5, 104)]
    local = [dict(row(9, 30, 105), complete=True, ticks=1,
                  volume_baseline_valid=True,
                  all_constituents_socket_observed=True)]
    monkeypatch.setattr(history, "fetch_history", lambda *a, **k: provider)
    monkeypatch.setattr(socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False, "reconnect_gap_detected": False,
    })
    monkeypatch.setattr(socket, "candle_snapshot", lambda *a, **k: local)

    result = history.fetch_strategy_history(
        "NSE:RELIANCE-EQ", "5", 23, now=now,
    )
    today_rows = [r for r in result if datetime.fromtimestamp(r["timestamp"], IST).date() == now.date()]
    # Keep the contiguous 09:15 provider opening prefix and overlay the
    # fresh validated 09:30 local candle. Later provider-only rows (10:00+)
    # must not be promoted into the equity live-session result.
    assert [r["close"] for r in today_rows] == ["100", "101", "102", "105"]
    assert [r["timestamp"] for r in today_rows] == sorted(
        r["timestamp"] for r in today_rows
    )
