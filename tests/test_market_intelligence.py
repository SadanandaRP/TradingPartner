from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from services import market_intelligence

IST = ZoneInfo("Asia/Kolkata")


def test_closed_market_uses_last_session_regime_but_never_authorizes_entries(monkeypatch):
    now = datetime(2026, 12, 5, 11, 0, tzinfo=IST)
    session = {
        "status": "CLOSED_WEEKEND",
        "label": "CLOSED · WEEKEND",
        "market_open": False,
        "calendar_verified": False,
        "reason": "Weekend",
    }
    monkeypatch.setattr(market_intelligence, "market_session_status", lambda moment: session)

    base5 = datetime(2026, 12, 4, 9, 15, tzinfo=IST)
    base15 = datetime(2026, 12, 1, 9, 15, tzinfo=IST)
    day1 = datetime(2026, 12, 3, 9, 15, tzinfo=IST)
    day2 = datetime(2026, 12, 4, 9, 15, tzinfo=IST)

    def candle(ts, close="100"):
        return {
            "timestamp": int(ts.timestamp()),
            "open": close,
            "high": str(float(close) + 1),
            "low": str(float(close) - 1),
            "close": close,
            "volume": "10000",
        }

    def fake_history(symbol, resolution, days):
        if symbol == "NSE:NIFTY50-INDEX" and resolution == "5":
            return [candle(base5 + timedelta(minutes=5 * i)) for i in range(60)]
        if symbol == "NSE:NIFTY50-INDEX" and resolution == "15":
            return [candle(base15 + timedelta(minutes=15 * i)) for i in range(60)]
        if symbol == "NSE:INDIAVIX-INDEX":
            return [candle(day1, "12"), candle(day2, "13")]
        return [candle(day1, "100"), candle(day2, "101")]

    monkeypatch.setattr(market_intelligence, "fetch_history", fake_history)
    monkeypatch.setattr(market_intelligence, "market_regime", lambda *args, **kwargs: {
        "regime": "BULL_TREND", "entries_allowed": True, "reason": "test regime"
    })

    result = market_intelligence.market_intelligence_snapshot(now, use_cache=False)

    assert result["market_session"]["status"] == "CLOSED_WEEKEND"
    assert result["regime"]["regime"] == "BULL_TREND"
    assert result["regime"]["is_current"] is False
    assert result["regime"]["data_basis"] == "LAST_COMPLETED_SESSION_CANDLES"
    assert result["regime"]["entries_allowed"] is False
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
