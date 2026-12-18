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
    monkeypatch.setattr(market_data, "assert_fyers_rest_available",
                        lambda: calls.append(("assert", None)))
    monkeypatch.setattr(market_data, "_wait_for_depth_rate_slot",
                        lambda *, max_wait_seconds: calls.append(("slot", max_wait_seconds)))
    monkeypatch.setattr(fyers_connection, "_invoke_fyers_rest",
                        lambda method, args, kwargs: {"s": "ok", "method": method, "kwargs": kwargs})

    result = fyers_connection.run_fyers_rest_call(
        "history", {"symbol": "NSE:RELIANCE-EQ"},
        rate_limit_wait_seconds=37.0,
    )

    assert result["s"] == "ok"
    assert calls == [("assert", None), ("slot", 37.0)]
    assert result["kwargs"] == {}
