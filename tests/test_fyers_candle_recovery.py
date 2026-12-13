from datetime import date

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

    monkeypatch.setattr(recovery, "fetch_history", forbidden, raising=False)
    monkeypatch.setattr(settings, "fyers_candle_recovery_enabled", False)

    result = recovery.recover_symbols(["NSE:RELIANCE-EQ"])

    assert result["status"] == "DISABLED"
    assert result["requested_symbols"] == 0
    assert calls == []


def test_explicit_recovery_fetches_requested_timeframes_and_wakes_existing_builder(monkeypatch):
    calls = []
    wakeups = []
    monkeypatch.setattr(settings, "fyers_candle_recovery_enabled", True)

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days, kwargs))
        return [{"timestamp": 1}]

    monkeypatch.setattr("services.fyers_history.fetch_history", fake_fetch)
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
    assert result["recovered_candles"] == 3
    assert wakeups == [True]


def test_recovery_rejects_unknown_symbols_and_unbounded_history(monkeypatch):
    monkeypatch.setattr(settings, "fyers_candle_recovery_enabled", True)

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
