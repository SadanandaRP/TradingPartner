from datetime import datetime
from zoneinfo import ZoneInfo

from routers.strategy import _bar_feed_fresh

IST = ZoneInfo("Asia/Kolkata")


def _bar(hour, minute):
    stamp = int(datetime(2026, 12, 7, hour, minute, tzinfo=IST).timestamp())
    return [{"timestamp": stamp}]


def test_completed_five_minute_bar_stays_fresh_until_next_interval_plus_grace():
    # 09:55–10:00 candle is still the latest completed 5m candle at 10:04.
    now = datetime(2026, 12, 7, 10, 4, tzinfo=IST)
    assert _bar_feed_fresh(_bar(9, 55), 5, now, 360)

    # At 10:07 its end-time age is 7 minutes, beyond the 6-minute window.
    stale_now = datetime(2026, 12, 7, 10, 7, tzinfo=IST)
    assert not _bar_feed_fresh(_bar(9, 55), 5, stale_now, 360)


def test_completed_fifteen_minute_bar_stays_fresh_until_next_interval_plus_grace():
    # 09:45–10:00 candle is still the latest completed 15m candle at 10:14.
    now = datetime(2026, 12, 7, 10, 14, tzinfo=IST)
    assert _bar_feed_fresh(_bar(9, 45), 15, now, 960)

    # At 10:17 its end-time age is 17 minutes, beyond the 16-minute window.
    stale_now = datetime(2026, 12, 7, 10, 17, tzinfo=IST)
    assert not _bar_feed_fresh(_bar(9, 45), 15, stale_now, 960)


def test_scanner_intraday_history_wait_uses_remaining_bounded_scan_budget(monkeypatch):
    import routers.strategy as strategy
    monkeypatch.setattr(strategy.time, "monotonic", lambda: 100.0)
    assert strategy._scanner_history_wait_seconds(400.0) == 65.0
    assert strategy._scanner_history_wait_seconds(130.0) == 30.0
    assert strategy._scanner_history_wait_seconds(99.0) == 0.0
