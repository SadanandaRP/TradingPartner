import pytest
from decimal import Decimal

from core.spec_controls import (
    CumulativeQuota, MarketRegime, Priority, SessionHysteresis,
    SlidingOpsLimiter, classify_regime, effective_limit, is_tick_aligned,
    parse_canonical_decimal,
)


def test_decimal_boundary_rejects_float_and_exponent():
    with pytest.raises(ValueError):
        parse_canonical_decimal(1.25)
    with pytest.raises(ValueError):
        parse_canonical_decimal("1e-3")
    assert is_tick_aligned("101.25", "0.05")
    assert not is_tick_aligned("101.23", "0.05")


def test_risk_limit_uses_strict_minimum():
    assert effective_limit("0.025", "0.01", "0.02") == Decimal("0.01")


def test_quota_priority_caps():
    q = CumulativeQuota(daily_limit=1000)
    assert q.reserve(Priority.P2_NEW_ENTRY, 650)
    assert not q.reserve(Priority.P2_NEW_ENTRY, 1)
    assert q.reserve(Priority.P0_EXIT_CANCEL, 200)
    assert not q.reserve(Priority.P0_EXIT_CANCEL, 1)


def test_sliding_ops_ceiling():
    limiter = SlidingOpsLimiter()
    assert all(limiter.allow(10.0) for _ in range(6))
    assert not limiter.allow(10.0)
    assert limiter.allow(11.0)


def _bull():
    return classify_regime(
        feed_ok=True, broker_connected=True, atr_percentile="50",
        above_open=True, above_ema20=True, ema_slope="0.1",
        plus_di="30", minus_di="10", adx="24", breadth="0.60",
    )


def test_regime_precedence_and_hysteresis():
    assert classify_regime(
        feed_ok=False, broker_connected=True, atr_percentile="99",
        above_open=True, above_ema20=True, ema_slope="1",
        plus_di="30", minus_di="10", adx="30", breadth="0.6",
    ) == MarketRegime.ABNORMAL_MARKET
    assert _bull() == MarketRegime.STRONG_BULLISH
    h = SessionHysteresis()
    assert h.observe("2026-12-07", _bull()) == MarketRegime.SIDEWAYS
    assert not h.entries_enabled
    assert h.observe("2026-12-07", _bull()) == MarketRegime.STRONG_BULLISH
    assert h.entries_enabled
    h.observe("2026-12-08", _bull())
    assert not h.entries_enabled
