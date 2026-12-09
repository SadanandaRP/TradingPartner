from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from services import premarket_intelligence as premarket

IST = ZoneInfo("Asia/Kolkata")


def test_daily_metrics_use_only_completed_daily_candles(monkeypatch):
    today = datetime(2026, 12, 7, 8, 30, tzinfo=IST).date()
    rows = []
    for i in range(21):
        day = today - timedelta(days=21 - i)
        close = 100 + i
        rows.append({
            "timestamp": datetime(day.year, day.month, day.day, 15, 30, tzinfo=IST).timestamp(),
            "open": str(close - 1), "high": str(close + 2),
            "low": str(close - 2), "close": str(close), "volume": "1000",
        })
    # A current-session candle must never be used in the pre-market calculation.
    rows.append({
        "timestamp": datetime(today.year, today.month, today.day, 9, 15, tzinfo=IST).timestamp(),
        "open": "999", "high": "1000", "low": "998", "close": "999", "volume": "999999",
    })
    monkeypatch.setattr(premarket, "fetch_history", lambda *args, **kwargs: rows)

    result = premarket._daily_metrics("TEST", today)

    assert result["status"] == "READY"
    assert result["previous_close"] == 120
    assert result["bias"] == "BULLISH"
    assert result["data_as_of"] == (today - timedelta(days=1)).isoformat()
    assert result["gap_status"] == "WAITING_FOR_VERIFIED_PREOPEN_PRICE"
    assert result["reference_upper"] > result["previous_close"]
    assert result["reference_lower"] < result["previous_close"]


def test_premarket_report_never_authorizes_entries(monkeypatch):
    monkeypatch.setattr(premarket, "WATCHLIST", {"AAA": "NSE:AAA-EQ", "BBB": "NSE:BBB-EQ"})
    monkeypatch.setattr(premarket, "_daily_metrics", lambda symbol, today: {
        "symbol": symbol, "status": "READY", "bias": "MIXED",
        "previous_close": 100, "change_5d_pct": 0, "change_20d_pct": 0,
        "atr14": 2, "atr14_pct": 2, "average_volume20": 1000,
        "last_session_volume": 900, "volume_ratio": 0.9,
        "high_20d": 105, "low_20d": 95, "reference_upper": 102,
        "reference_lower": 98, "gap_status": "WAITING_FOR_VERIFIED_PREOPEN_PRICE",
        "rationale": "test", "data_as_of": (today - timedelta(days=1)).isoformat(),
    })
    premarket._stop.clear()

    result = premarket.run_premarket_analysis(
        now=datetime(2026, 12, 7, 8, 30, tzinfo=IST)
    )

    assert result["status"] == "COMPLETE"
    assert result["completed"] == 2
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False



def test_automatic_schedule_runs_on_time_and_late_start_once_per_session():
    calendar = {"available": True, "holidays": set()}
    before_window = datetime(2026, 12, 8, 8, 29, tzinfo=IST)
    normal_start = datetime(2026, 12, 8, 8, 30, tzinfo=IST)
    late_start = datetime(2026, 12, 8, 10, 5, tzinfo=IST)

    assert premarket._automatic_run_reason(before_window, calendar, None) is None
    assert premarket._automatic_run_reason(normal_start, calendar, None) == "SCHEDULED"
    assert premarket._automatic_run_reason(late_start, calendar, None) == "LATE_START"
    assert premarket._automatic_run_reason(
        late_start, calendar, late_start.date().isoformat()
    ) is None


def test_automatic_schedule_waits_for_verified_trading_calendar_and_skips_holidays():
    day = datetime(2026, 12, 8, 10, 5, tzinfo=IST)
    assert premarket._automatic_run_reason(day, {"available": False}, None) is None
    assert premarket._automatic_run_reason(
        day, {"available": True, "holidays": {day.date().isoformat()}}, None
    ) is None
