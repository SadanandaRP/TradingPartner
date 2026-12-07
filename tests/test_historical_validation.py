from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from services.historical_validation import (
    generate_point_in_time_signals, regime_breakdown, parameter_sensitivity,
)

IST = ZoneInfo("Asia/Kolkata")


def _daily(symbol_shift=0):
    start = datetime(2026, 10, 1, 9, 15, tzinfo=IST)
    rows = []
    for i in range(30):
        close = 100 + symbol_shift + i * .1
        rows.append({
            "timestamp": int((start + timedelta(days=i)).timestamp()),
            "open": str(close - .2), "high": str(close + 1),
            "low": str(close - 1), "close": str(close), "volume": "100000",
        })
    return rows


def _intraday():
    rows = []
    for day in (2, 3, 4):
        start = datetime(2026, 12, day, 9, 15, tzinfo=IST)
        for i in range(75):
            close = 120 + (i % 8) * .05
            rows.append({
                "timestamp": int((start + timedelta(minutes=5 * i)).timestamp()),
                "open": str(close - .03), "high": str(close + .25),
                "low": str(close - .25), "close": str(close), "volume": "1000",
            })
    return rows


def test_point_in_time_replay_only_returns_timestamped_research_signals():
    daily = _daily()
    index_daily = _daily(-5)
    result = generate_point_in_time_signals(
        {"TCS": _intraday()}, {"TCS": daily}, {"TCS": ".05"}, index_daily
    )
    assert result["method"] == "COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
    assert all(row["timestamp"] <= _intraday()[-1]["timestamp"] for row in result["signals"])


def test_regime_breakdown_uses_trade_regime_attribution():
    result = regime_breakdown([
        {"regime_proxy": "BULLISH_DAILY_PROXY", "net_pnl": "100"},
        {"regime_proxy": "BULLISH_DAILY_PROXY", "net_pnl": "-50"},
        {"regime_proxy": "SIDEWAYS_DAILY_PROXY", "net_pnl": "25"},
    ])
    assert result["BULLISH_DAILY_PROXY"]["trades"] == 2
    assert result["BULLISH_DAILY_PROXY"]["net_pnl"] == "50"
    assert result["SIDEWAYS_DAILY_PROXY"]["trades"] == 1


def test_parameter_sensitivity_keeps_production_baseline_explicit():
    result = parameter_sensitivity(
        {"TCS": _intraday()}, {"TCS": _daily()}, {"TCS": ".05"}, _daily(-5)
    )
    assert result["baseline_threshold"] == "75"
    assert set(result["thresholds"]) == {"70", "75", "80"}
