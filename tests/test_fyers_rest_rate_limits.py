import time

from services import market_data
from services import fyers_connection


def test_standard_plan_per_second_minus_360_does_not_create_daily_cooldown(monkeypatch):
    monkeypatch.setattr(market_data, "_REST_COOLDOWN_UNTIL", 0.0)
    market_data.record_fyers_rate_limit({
        "code": -360,
        "message": "You've reached the Standard plan limit of 5 requests/second.",
    })
    remaining = market_data._REST_COOLDOWN_UNTIL - time.time()
    assert 0 < remaining <= 3


def test_explicit_daily_quota_still_pauses_until_next_ist_day(monkeypatch):
    monkeypatch.setattr(market_data, "_REST_COOLDOWN_UNTIL", 0.0)
    market_data.record_fyers_rate_limit({
        "code": -360,
        "message": "Daily API quota exceeded: 5000 requests/day.",
    })
    remaining = market_data._REST_COOLDOWN_UNTIL - time.time()
    assert remaining > 60


def test_generic_minus_360_uses_short_backoff_not_midnight(monkeypatch):
    monkeypatch.setattr(market_data, "_REST_COOLDOWN_UNTIL", 0.0)
    market_data.record_fyers_rate_limit({"code": -360, "message": "Rate limit exceeded"})
    remaining = market_data._REST_COOLDOWN_UNTIL - time.time()
    assert 0 < remaining <= 6


def test_rest_dispatch_uses_one_central_budget_gate(monkeypatch):
    calls = []
    monkeypatch.setattr(market_data, "wait_for_fyers_rest_available",
                        lambda *, max_wait_seconds: calls.append(("cooldown", max_wait_seconds)))
    monkeypatch.setattr(market_data, "_wait_for_depth_rate_slot",
                        lambda *, max_wait_seconds: calls.append(("slot", max_wait_seconds)))
    monkeypatch.setattr(fyers_connection, "_invoke_fyers_rest",
                        lambda method, args, kwargs, dispatch_timestamp_callback: {"s": "ok", "method": method, "kwargs": kwargs})

    result = fyers_connection.run_fyers_rest_call(
        "history", {"symbol": "NSE:RELIANCE-EQ"},
        rate_limit_wait_seconds=37.0,
    )

    assert result["s"] == "ok"
    assert calls[0] == ("cooldown", 37.0)
    assert calls[1][0] == "slot"
    assert 0 <= calls[1][1] <= 37.0
    assert result["kwargs"] == {}


def test_rest_dispatch_waits_for_short_cooldown_within_history_budget(monkeypatch):
    calls = []
    monkeypatch.setattr(
        market_data, "wait_for_fyers_rest_available",
        lambda *, max_wait_seconds: calls.append(("cooldown", max_wait_seconds)),
    )
    monkeypatch.setattr(
        market_data, "_wait_for_depth_rate_slot",
        lambda *, max_wait_seconds: calls.append(("slot", max_wait_seconds)),
    )
    monkeypatch.setattr(
        fyers_connection, "_invoke_fyers_rest",
        lambda method, args, kwargs, dispatch_timestamp_callback: {"s": "ok"},
    )

    result = fyers_connection.run_fyers_rest_call(
        "history", {}, rate_limit_wait_seconds=65.0,
    )

    assert result == {"s": "ok"}
    assert calls[0] == ("cooldown", 65.0)
    assert calls[1][0] == "slot"
    assert 0 <= calls[1][1] <= 65.0


def test_wait_for_fyers_rest_available_waits_out_short_cooldown(monkeypatch):
    sleeps = []
    fake_clock = {"mono": 100.0, "wall": 100.0}
    monkeypatch.setattr(market_data.time, "monotonic", lambda: fake_clock["mono"])
    monkeypatch.setattr(market_data.time, "time", lambda: fake_clock["wall"])
    def fake_sleep(seconds):
        sleeps.append(seconds)
        fake_clock["mono"] += seconds
        fake_clock["wall"] += seconds
    monkeypatch.setattr(market_data.time, "sleep", fake_sleep)
    monkeypatch.setattr(market_data, "_REST_COOLDOWN_UNTIL", 102.0)

    market_data.wait_for_fyers_rest_available(max_wait_seconds=5.0)

    assert sleeps == [2.0]


def test_wait_for_fyers_rest_fails_fast_on_extended_daily_cooldown(monkeypatch):
    fake_clock = {"mono": 100.0, "wall": 100.0}
    monkeypatch.setattr(market_data.time, "monotonic", lambda: fake_clock["mono"])
    monkeypatch.setattr(market_data.time, "time", lambda: fake_clock["wall"])
    monkeypatch.setattr(
        market_data.time, "sleep",
        lambda seconds: (_ for _ in ()).throw(AssertionError("must not sleep")),
    )
    monkeypatch.setattr(market_data, "_REST_COOLDOWN_UNTIL", 100.0 + 3600.0)

    try:
        market_data.wait_for_fyers_rest_available(max_wait_seconds=65.0)
    except market_data.MarketDataUnavailable as exc:
        assert "cooldown remains active" in str(exc)
    else:
        raise AssertionError("extended cooldown should fail fast")


def test_rest_executor_has_bounded_shutdown_and_can_be_recreated(monkeypatch):
    class FakeExecutor:
        def __init__(self):
            self.shutdown_args = None
            self._threads = set()
        def shutdown(self, *, wait, cancel_futures):
            self.shutdown_args = (wait, cancel_futures)
    fake = FakeExecutor()
    monkeypatch.setattr(fyers_connection, "_REST_EXECUTOR", fake)
    monkeypatch.setattr(fyers_connection, "_REST_FUTURES", set())
    result = fyers_connection.shutdown_fyers_rest_executor(timeout=0.0)
    assert fake.shutdown_args == (False, True)
    assert result["shutdown_requested"] is True
    assert result["pending_after_timeout"] == 0
    assert fyers_connection._REST_EXECUTOR is None
