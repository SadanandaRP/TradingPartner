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
    assert result["regime"]["breadth"]["symbols_with_data"] == len(market_intelligence.WATCHLIST)
    assert result["regime"]["breadth"]["unchanged_or_missing"] == 0


def test_missing_opening_index_bars_keeps_regime_research_only(monkeypatch):
    from routers import strategy

    def unexpected_market_regime(*args, **kwargs):
        raise AssertionError("Incomplete intraday context must not classify or authorize a regime.")

    monkeypatch.setattr(strategy, "market_regime", unexpected_market_regime)
    result = strategy._research_market_regime(
        [], [], 14.0, False, 12, 8, 20, False,
        "NIFTY_COMPLETED_5M_15M_CONTEXT_NOT_FRESH",
    )

    assert result["regime"] == "ABNORMAL_MARKET"
    assert result["entries_allowed"] is False
    assert result["reason"] == "MARKET_CONTEXT_INCOMPLETE"
    assert "NIFTY_COMPLETED_5M_15M_CONTEXT_NOT_FRESH" in result["classification_reasons"]
    assert "FRESH_COMPLETED_VIX_5M_REQUIRED" in result["classification_reasons"]


def test_fresh_market_context_still_uses_normal_regime_classifier(monkeypatch):
    from routers import strategy

    expected = {"regime": "BULL_TREND", "entries_allowed": True}
    called = {}
    def classify(index5, index15, vix, up, down, observed):
        called["args"] = (index5, index15, vix, up, down, observed)
        return expected

    monkeypatch.setattr(strategy, "market_regime", classify)
    result = strategy._research_market_regime(
        [{"timestamp": 1}], [{"timestamp": 2}], 13.5, True, 14, 6, 20, True
    )

    assert result is expected
    assert called["args"] == ([{"timestamp": 1}], [{"timestamp": 2}], 13.5, 14, 6, 20)


def test_stale_vix_keeps_market_regime_non_authorizing_even_with_fresh_index(monkeypatch):
    from routers import strategy

    monkeypatch.setattr(strategy, "market_regime", lambda *args: {
        "regime": "BULL_TREND", "entries_allowed": True
    })
    result = strategy._research_market_regime(
        [{"timestamp": 1}], [{"timestamp": 2}], 13.5, False, 14, 6, 20, True
    )

    assert result["regime"] == "ABNORMAL_MARKET"
    assert result["entries_allowed"] is False
    assert result["classification_reasons"] == ["FRESH_COMPLETED_VIX_5M_REQUIRED"]


def test_breadth_minimum_scales_to_small_configured_universes():
    assert market_intelligence._minimum_breadth_coverage(50) == 20
    assert market_intelligence._minimum_breadth_coverage(26) == 20
    assert market_intelligence._minimum_breadth_coverage(8) == 8
