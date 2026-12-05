"""Pure, fail-closed controls from the v22 specification.

This module is deliberately not an execution gateway and cannot submit broker orders.
It provides deterministic primitives for PAPER/RESEARCH validation.
"""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum
import re
import time
from typing import Iterable

_CANONICAL_DECIMAL = re.compile(r"^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$")


def parse_canonical_decimal(value: object, *, field: str = "value") -> Decimal:
    """Accept canonical decimal strings/integers; reject floats and exponent notation."""
    if isinstance(value, bool) or isinstance(value, float):
        raise ValueError(f"{field} must not be a Python float")
    if isinstance(value, int):
        raw = str(value)
    elif isinstance(value, str):
        raw = value
    else:
        raise ValueError(f"{field} must be a canonical decimal string or integer")
    if not _CANONICAL_DECIMAL.fullmatch(raw):
        raise ValueError(f"{field} is not a canonical decimal")
    try:
        result = Decimal(raw)
    except InvalidOperation as exc:
        raise ValueError(f"{field} is not a valid decimal") from exc
    if not result.is_finite():
        raise ValueError(f"{field} must be finite")
    return result


def is_tick_aligned(price: object, tick_size: object) -> bool:
    p = parse_canonical_decimal(price, field="price")
    tick = parse_canonical_decimal(tick_size, field="tick_size")
    if tick <= 0:
        raise ValueError("tick_size must be positive")
    return p % tick == 0


def effective_limit(global_limit: object, phase_limit: object, account_limit: object) -> Decimal:
    limits = [
        parse_canonical_decimal(global_limit, field="global_limit"),
        parse_canonical_decimal(phase_limit, field="phase_limit"),
        parse_canonical_decimal(account_limit, field="account_limit"),
    ]
    if any(x < 0 for x in limits):
        raise ValueError("risk limits cannot be negative")
    return min(limits)


class Priority(str, Enum):
    P0_EXIT_CANCEL = "P0_EXIT_CANCEL"
    P1_PROTECTIVE_SL = "P1_PROTECTIVE_SL"
    P2_NEW_ENTRY = "P2_NEW_ENTRY"


@dataclass
class CumulativeQuota:
    """Daily cumulative quota reservations with protected priority ceilings."""
    daily_limit: int
    used: int = 0

    _CEILINGS = {
        Priority.P0_EXIT_CANCEL: Decimal("0.85"),
        Priority.P1_PROTECTIVE_SL: Decimal("0.80"),
        Priority.P2_NEW_ENTRY: Decimal("0.65"),
    }

    def reserve(self, priority: Priority, units: int = 1) -> bool:
        if units < 1 or self.daily_limit < 1 or self.used < 0:
            raise ValueError("quota units and daily_limit must be positive")
        ceiling = int(Decimal(self.daily_limit) * self._CEILINGS[priority])
        if self.used + units > ceiling:
            return False
        self.used += units
        return True

    @property
    def untouched_headroom(self) -> int:
        return max(0, self.daily_limit - int(self.daily_limit * Decimal("0.85")) - self.used)


class SlidingOpsLimiter:
    """Conservative client-side sliding 1-second ceiling; broker feedback remains authoritative."""
    def __init__(self, max_ops: int = 6, window_seconds: float = 1.0):
        if max_ops < 1 or window_seconds <= 0:
            raise ValueError("invalid sliding-window configuration")
        self.max_ops = max_ops
        self.window_seconds = window_seconds
        self._submissions: deque[float] = deque()

    def allow(self, now: float | None = None) -> bool:
        current = time.monotonic() if now is None else now
        while self._submissions and current - self._submissions[0] >= self.window_seconds:
            self._submissions.popleft()
        if len(self._submissions) >= self.max_ops:
            return False
        self._submissions.append(current)
        return True


class MarketRegime(str, Enum):
    ABNORMAL_MARKET = "ABNORMAL_MARKET"
    HIGH_VOLATILITY = "HIGH_VOLATILITY"
    STRONG_BULLISH = "STRONG_BULLISH"
    WEAK_BULLISH = "WEAK_BULLISH"
    STRONG_BEARISH = "STRONG_BEARISH"
    WEAK_BEARISH = "WEAK_BEARISH"
    SIDEWAYS = "SIDEWAYS"


def classify_regime(*, feed_ok: bool, broker_connected: bool, atr_percentile: object,
                    above_open: bool, above_ema20: bool, ema_slope: object,
                    plus_di: object, minus_di: object, adx: object, breadth: object) -> MarketRegime:
    """Classify one completed 15m candle, applying the required disjoint precedence."""
    if not feed_ok or not broker_connected:
        return MarketRegime.ABNORMAL_MARKET
    if parse_canonical_decimal(atr_percentile, field="atr_percentile") >= Decimal("92"):
        return MarketRegime.HIGH_VOLATILITY

    slope = parse_canonical_decimal(ema_slope, field="ema_slope")
    pdi = parse_canonical_decimal(plus_di, field="plus_di")
    mdi = parse_canonical_decimal(minus_di, field="minus_di")
    strength = parse_canonical_decimal(adx, field="adx")
    br = parse_canonical_decimal(breadth, field="breadth")

    bull = above_open and above_ema20 and slope >= 0 and pdi > mdi
    bear = (not above_open) and (not above_ema20) and slope <= 0 and mdi > pdi
    if bull and strength >= 22 and br >= Decimal("0.53"):
        return MarketRegime.STRONG_BULLISH
    if bull and ((Decimal("18") <= strength < Decimal("22") and br >= Decimal("0.50"))
                 or (strength >= 22 and Decimal("0.50") <= br < Decimal("0.53"))):
        return MarketRegime.WEAK_BULLISH
    if bear and strength >= 22 and br <= Decimal("0.47"):
        return MarketRegime.STRONG_BEARISH
    if bear and ((Decimal("18") <= strength < Decimal("22") and br < Decimal("0.50"))
                 or (strength >= 22 and Decimal("0.47") < br < Decimal("0.50"))):
        return MarketRegime.WEAK_BEARISH
    return MarketRegime.SIDEWAYS


@dataclass
class SessionHysteresis:
    """Requires two consecutive qualifying completed candles in the current session."""
    session_date: str | None = None
    _candidate: MarketRegime | None = None
    _count: int = 0

    def reset(self, session_date: str) -> None:
        self.session_date = session_date
        self._candidate = None
        self._count = 0

    def observe(self, session_date: str, regime: MarketRegime) -> MarketRegime:
        if self.session_date != session_date:
            self.reset(session_date)
        directional = regime in {
            MarketRegime.STRONG_BULLISH, MarketRegime.WEAK_BULLISH,
            MarketRegime.STRONG_BEARISH, MarketRegime.WEAK_BEARISH,
        }
        if not directional:
            self._candidate = None
            self._count = 0
            return regime
        if regime == self._candidate:
            self._count += 1
        else:
            self._candidate = regime
            self._count = 1
        return regime if self._count >= 2 else MarketRegime.SIDEWAYS

    @property
    def entries_enabled(self) -> bool:
        return self._count >= 2 and self._candidate is not None
