"""Incremental indicators for completed historical replay candles only."""
from collections import deque
from decimal import Decimal

from core.time_utils import epoch_ist_date, normalize_epoch_seconds
from services.strategy_engine import dec
from services.historical_replay_policy import (
    STRATEGY_EMA_PERIOD, STRATEGY_ATR_PERIOD, STRATEGY_ADX_PERIOD, STRATEGY_RVOL_PERIOD,
)

D = Decimal


class _WilderADX:
    def __init__(self, period):
        self.period = period
        self.previous = None
        self.plus_seed, self.minus_seed, self.tr_seed, self.dx_seed = [], [], [], []
        self.plus = self.minus = self.tr = self.value = None
        self.plus_di = self.minus_di = None

    def push(self, candle):
        high, low, close = (dec(candle[key]) for key in ("high", "low", "close"))
        previous = self.previous
        self.previous = (high, low, close)
        if previous is None:
            return
        ph, pl, pc = previous
        up, down = high-ph, pl-low
        plus = max(up, D(0)) if up > down and up > 0 else D(0)
        minus = max(down, D(0)) if down > up and down > 0 else D(0)
        tr = max(high-low, abs(high-pc), abs(low-pc))
        if self.plus is None:
            self.plus_seed.append(plus)
            self.minus_seed.append(minus)
            self.tr_seed.append(tr)
            if len(self.plus_seed) < self.period:
                return
            self.plus = sum(self.plus_seed, D(0))
            self.minus = sum(self.minus_seed, D(0))
            self.tr = sum(self.tr_seed, D(0))
        else:
            self.plus = self.plus-self.plus/self.period+plus
            self.minus = self.minus-self.minus/self.period+minus
            self.tr = self.tr-self.tr/self.period+tr
        self.plus_di = self.plus / self.tr * D(100) if self.tr > 0 else None
        self.minus_di = self.minus / self.tr * D(100) if self.tr > 0 else None
        denominator = self.plus+self.minus
        dx = D(0) if self.tr == 0 or denominator == 0 else (
            abs(self.plus-self.minus)/denominator*D(100)
        )
        if self.value is None:
            self.dx_seed.append(dx)
            if len(self.dx_seed) == self.period:
                self.value = sum(self.dx_seed, D(0))/self.period
        else:
            self.value = (self.value*(self.period-1)+dx)/self.period


class HistoricalIndicatorState:
    """Match batch indicators and track completed-15m EMA20 slope and Wilder DI."""
    def __init__(self, *, ema_period=STRATEGY_EMA_PERIOD, atr_period=STRATEGY_ATR_PERIOD,
                 adx_period=STRATEGY_ADX_PERIOD):
        self.ema_period, self.atr_period = ema_period, atr_period
        self.count = 0
        self.ema_seed, self.atr_seed = [], []
        self.volumes = deque(maxlen=STRATEGY_RVOL_PERIOD)
        self.previous_ema = None
        self.atr_sample = deque(maxlen=100)
        self.ema = self.atr = self.rvol = self.vwap = None
        self.previous_close = self.session = None
        self.pv = self.volume = D(0)
        self.adx = _WilderADX(adx_period)
        self.ema20_15m_seed = []
        self.ema20_15m = self.previous_ema20_15m = None
        self.last_5m = self.last_15m = None

    def push_5m(self, candle):
        high, low, close, volume = (dec(candle[key]) for key in ("high", "low", "close", "volume"))
        stamp = normalize_epoch_seconds(candle["timestamp"])
        if self.last_5m is not None and stamp <= self.last_5m:
            raise ValueError("Historical indicator candles must be strictly ordered")
        self.last_5m = stamp
        self.count += 1
        self.previous_ema = self.ema
        if self.ema is None:
            self.ema_seed.append(close)
            if len(self.ema_seed) == self.ema_period:
                self.ema = sum(self.ema_seed, D(0))/self.ema_period
        else:
            alpha = D(2)/(self.ema_period+1)
            self.ema = close*alpha+self.ema*(1-alpha)
        prior = close if self.previous_close is None else self.previous_close
        tr = max(high-low, abs(high-prior), abs(low-prior))
        if self.atr is None:
            self.atr_seed.append(tr)
            if len(self.atr_seed) == self.atr_period:
                self.atr = sum(self.atr_seed, D(0))/self.atr_period
        else:
            self.atr = (self.atr*(self.atr_period-1)+tr)/self.atr_period
        if self.atr is not None and self.atr > 0:
            self.atr_sample.append(self.atr)
        self.previous_close = close
        day = epoch_ist_date(stamp)
        if day != self.session:
            self.pv = self.volume = D(0)
            self.session = day
        self.pv += (high+low+close)/3*volume
        self.volume += volume
        self.vwap = self.pv/self.volume if self.volume else None
        average = (sum(self.volumes, D(0))/STRATEGY_RVOL_PERIOD
                   if len(self.volumes) == STRATEGY_RVOL_PERIOD else D(0))
        self.rvol = volume/average if average else None
        self.volumes.append(volume)

    def push_15m(self, candle):
        stamp = normalize_epoch_seconds(candle["timestamp"])
        if self.last_15m is not None and stamp <= self.last_15m:
            raise ValueError("Historical 15m indicator candles must be strictly ordered")
        self.last_15m = stamp
        self.previous_ema20_15m = self.ema20_15m
        close = dec(candle["close"])
        if self.ema20_15m is None:
            self.ema20_15m_seed.append(close)
            if len(self.ema20_15m_seed) == self.ema_period:
                self.ema20_15m = sum(self.ema20_15m_seed, D(0)) / self.ema_period
        else:
            alpha = D(2) / (self.ema_period + 1)
            self.ema20_15m = close * alpha + self.ema20_15m * (D(1) - alpha)
        self.adx.push(candle)

    def market_evidence(self, index_15m_state):
        """Supply the same indicator values used by the batch regime calculation."""
        return {"ema20_previous": index_15m_state.previous_ema,
                "ema20": index_15m_state.ema, "adx14": index_15m_state.adx.value,
                "atr14_sample": tuple(self.atr_sample)}

    def snapshot(self):
        return {"timestamp_5m": self.last_5m, "timestamp_15m": self.last_15m,
                "ema20": self.ema, "atr14": self.atr, "vwap": self.vwap,
                "relative_volume20": self.rvol, "adx14": self.adx.value,
                "ema20_15m_previous": self.previous_ema20_15m,
                "ema20_15m": self.ema20_15m,
                "plus_di14_15m": self.adx.plus_di,
                "minus_di14_15m": self.adx.minus_di}
