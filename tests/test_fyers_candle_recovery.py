from datetime import date, datetime
from types import SimpleNamespace

from core.config import settings
from services import fyers_candle_recovery as recovery


def test_candle_recovery_is_disabled_by_default():
    assert settings.fyers_candle_recovery_enabled is False
    assert recovery.recovery_status() == {
        "enabled": False,
        "worker_started": False,
        "automatic_trigger": "DISABLED",
        "status": "DISABLED",
    }


def test_disabled_recovery_makes_no_history_requests(monkeypatch):
    calls = []

    def forbidden(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("disabled recovery must not call FYERS")

    monkeypatch.setattr(recovery, "settings", SimpleNamespace(fyers_candle_recovery_enabled=False))
    monkeypatch.setattr("services.fyers_history.fetch_history", forbidden)

    result = recovery.recover_symbols(["NSE:RELIANCE-EQ"])

    assert result["status"] == "DISABLED"
    assert result["requested_symbols"] == 0
    assert calls == []


def test_explicit_recovery_fetches_requested_timeframes_and_wakes_existing_builder(monkeypatch):
    calls = []
    wakeups = []
    monkeypatch.setattr(recovery, "settings", SimpleNamespace(fyers_candle_recovery_enabled=True))

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days, kwargs))
        return [{"timestamp": 1}]

    monkeypatch.setattr("services.fyers_history.fetch_history", fake_fetch)
    monkeypatch.setattr(
        "services.fyers_data_socket.candle_snapshot",
        lambda *args, **kwargs: [],
    )
    monkeypatch.setattr(
        "services.fyers_data_socket.history_bootstrap_snapshot",
        lambda *args, **kwargs: {"completed_candles": 0},
    )
    monkeypatch.setattr(
        "services.fyers_data_socket.request_candle_rebuild",
        lambda: wakeups.append(True) or True,
    )

    result = recovery.recover_symbols(
        ["NSE:RELIANCE-EQ"],
        resolutions=("1", "5", "15"),
        session_date=date(2026, 12, 11),
    )

    assert [call[1] for call in calls] == ["1", "5", "15"]
    assert all(call[3]["use_cache"] is False for call in calls)
    assert result["status"] == "COMPLETED"
    assert result["completed_requests"] == 3
    assert result["provider_candles"] == 3
    assert result["newly_added_candles"] == 0
    assert wakeups == [True]


def test_recovery_rejects_unknown_symbols_and_unbounded_history(monkeypatch):
    monkeypatch.setattr(recovery, "settings", SimpleNamespace(fyers_candle_recovery_enabled=True))

    try:
        recovery.recover_symbols(["NSE:NOT-IN-UNIVERSE-EQ"])
    except ValueError as exc:
        assert "outside the configured universe" in str(exc)
    else:
        raise AssertionError("unknown symbols must be rejected")

    try:
        recovery.recover_symbols(["NSE:RELIANCE-EQ"], days=20)
    except ValueError as exc:
        assert "1 or 2" in str(exc)
    else:
        raise AssertionError("recovery history windows must remain bounded")



def test_scanner_history_does_not_auto_recover_while_feature_is_disabled(monkeypatch):
    from services import fyers_history as history

    now = datetime(2026, 12, 11, 10, 0, tzinfo=__import__("zoneinfo").ZoneInfo("Asia/Kolkata"))
    monkeypatch.setattr(
        history, "settings",
        SimpleNamespace(fyers_candle_recovery_enabled=False),
    )
    monkeypatch.setattr(history, "fetch_history", lambda *args, **kwargs: [])
    monkeypatch.setattr(
        "services.fyers_data_socket.snapshot",
        lambda: {"connected": True, "recovery_required": False, "reconnect_gap_detected": False},
    )
    monkeypatch.setattr("services.fyers_data_socket.candle_snapshot", lambda *args, **kwargs: [])
    monkeypatch.setattr(
        history, "_recover_confirmed_1m_gaps",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("automatic candle recovery must remain disabled")
        ),
    )

    assert history.fetch_strategy_history("RELIANCE", "5", 1, now=now) == []
