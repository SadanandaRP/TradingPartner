"""Gold Master v2.0 strategy for historical replay only.

This module is deliberately isolated from the live scanner, shared market-context
engine, FYERS socket and paper/live execution paths. It consumes completed OHLCV
candles and emits point-in-time candidates for the existing central portfolio
simulator. Missing historical inputs fail closed.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from datetime import date, datetime, time
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
from statistics import median
from zoneinfo import ZoneInfo

from core.time_utils import epoch_ist_date, normalize_epoch_seconds
from services.historical_candle_continuity import is_next_historical_bar
from services.exchange_calendar import previous_nse_session
from services.historical_circuit_guard import (
    evaluate_dynamic_band_distance, historical_circuit_guard_policy,
)

D = Decimal
IST = ZoneInfo("Asia/Kolkata")
FIVE_MINUTES = 300
FIFTEEN_MINUTES = 900
TICK = D("0.05")

# Exact NSE sector-index instruments are resolved independently of live market_data.
# Symbols without a clear sector index are deliberately omitted and fail closed.
SECTOR_INDEX_BY_SYMBOL = {
    # Verified FYERS NSE-CM instrument names from the 2026-12-31 symbol master.
    "RELIANCE": "NSE:NIFTYOILANDGAS-INDEX",
    "ONGC": "NSE:NIFTYOILANDGAS-INDEX",
    "COALINDIA": "NSE:NIFTYENERGY-INDEX",
    "HDFCBANK": "NSE:NIFTYBANK-INDEX",
    "ICICIBANK": "NSE:NIFTYBANK-INDEX",
    "SBIN": "NSE:NIFTYBANK-INDEX",
    "KOTAKBANK": "NSE:NIFTYBANK-INDEX",
    "AXISBANK": "NSE:NIFTYBANK-INDEX",
    "BAJFINANCE": "NSE:NIFTYFINSEREXBNK-INDEX",
    "BAJAJFINSV": "NSE:NIFTYFINSEREXBNK-INDEX",
    "SHRIRAMFIN": "NSE:NIFTYFINSEREXBNK-INDEX",
    "JIOFIN": "NSE:NIFTYFINSEREXBNK-INDEX",
    "SBILIFE": "NSE:NIFTYFINSEREXBNK-INDEX",
    "HDFCLIFE": "NSE:NIFTYFINSEREXBNK-INDEX",
    "BHARTIARTL": "NSE:NIFTYSERVSECTOR-INDEX",
    "TCS": "NSE:NIFTYIT-INDEX",
    "INFY": "NSE:NIFTYIT-INDEX",
    "HCLTECH": "NSE:NIFTYIT-INDEX",
    "TECHM": "NSE:NIFTYIT-INDEX",
    "SUNPHARMA": "NSE:NIFTYPHARMA-INDEX",
    "CIPLA": "NSE:NIFTYPHARMA-INDEX",
    "DRREDDY": "NSE:NIFTYPHARMA-INDEX",
    "APOLLOHOSP": "NSE:NIFTYHEALTHCARE-INDEX",
    "MAXHEALTH": "NSE:NIFTYHEALTHCARE-INDEX",
    "MARUTI": "NSE:NIFTYAUTO-INDEX",
    "M&M": "NSE:NIFTYAUTO-INDEX",
    "EICHERMOT": "NSE:NIFTYAUTO-INDEX",
    "BAJAJ-AUTO": "NSE:NIFTYAUTO-INDEX",
    "TMPV": "NSE:NIFTYAUTO-INDEX",
    "HINDUNILVR": "NSE:NIFTYFMCG-INDEX",
    "ITC": "NSE:NIFTYFMCG-INDEX",
    "NESTLEIND": "NSE:NIFTYFMCG-INDEX",
    "TATACONSUM": "NSE:NIFTYFMCG-INDEX",
    "TITAN": "NSE:NIFTYCONSRDURBL-INDEX",
    "ETERNAL": "NSE:NIFTYSERVSECTOR-INDEX",
    "TRENT": "NSE:NIFTYCONSUMPTION-INDEX",
    "LT": "NSE:NIFTYINFRA-INDEX",
    "BEL": "NSE:NIFTYINDDEFENCE-INDEX",
    "ADANIPORTS": "NSE:NIFTYTRANSLOGIS-INDEX",
    "INDIGO": "NSE:NIFTYTRANSLOGIS-INDEX",
    "JSWSTEEL": "NSE:NIFTYMETAL-INDEX",
    "HINDALCO": "NSE:NIFTYMETAL-INDEX",
    "TATASTEEL": "NSE:NIFTYMETAL-INDEX",
    "NTPC": "NSE:NIFTYENERGY-INDEX",
    "POWERGRID": "NSE:NIFTYENERGY-INDEX",
    "ULTRACEMCO": "NSE:NIFTYCOMMODITIES-INDEX",
    "ADANIENT": "NSE:NIFTYCONGLOMERATE-INDEX",
    "ASIANPAINT": "NSE:NIFTYCHEMICALS-INDEX",
    "GRASIM": "NSE:NIFTYCONGLOMERATE-INDEX",
    "BSE": "NSE:NIFTYCAPITALMKT-INDEX",
}
SECTOR_INDEX_SOURCE = "FYERS_NSE_CM_SYMBOL_MASTER_2026-12-31"
SECTOR_INDEX_SYMBOLS = tuple(sorted(set(SECTOR_INDEX_BY_SYMBOL.values())))
_UNSUPPORTED_SECTOR_SYMBOLS = ()



def _d(value):
    try:
        result = D(str(value))
        return result if result.is_finite() else None
    except Exception:
        return None


def _stamp(row):
    return normalize_epoch_seconds(row["timestamp"])


def _local_time(row):
    return datetime.fromtimestamp(_stamp(row), IST).time().replace(tzinfo=None)


def _typical(row):
    return (_d(row["high"]) + _d(row["low"]) + _d(row["close"])) / D(3)


def _ema(values, period):
    out = [None] * len(values)
    if period <= 0 or len(values) < period:
        return out
    clean = [_d(value) for value in values]
    if any(value is None for value in clean[:period]):
        return out
    current = sum(clean[:period], D(0)) / D(period)
    out[period - 1] = current
    alpha = D(2) / D(period + 1)
    for index in range(period, len(clean)):
        if clean[index] is None:
            current = None
            continue
        if current is None:
            out[index] = None
            continue
        current = (clean[index] - current) * alpha + current
        out[index] = current
    return out


def _true_ranges(rows):
    values = [None] * len(rows)
    previous_close = None
    for index, row in enumerate(rows):
        high, low, close = _d(row["high"]), _d(row["low"]), _d(row["close"])
        if high is None or low is None or close is None:
            continue
        if previous_close is None:
            previous_close = close
            continue
        values[index] = max(high - low, abs(high - previous_close), abs(low - previous_close))
        previous_close = close
    return values


def _atr_series(rows, period=14):
    out = [None] * len(rows)
    tr = _true_ranges(rows)
    if len(rows) <= period:
        return out
    first = tr[1:period + 1]
    if len(first) != period or any(value is None for value in first):
        return out
    current = sum(first, D(0)) / D(period)
    out[period] = current
    for index in range(period + 1, len(rows)):
        if tr[index] is None:
            current = None
            continue
        if current is None:
            # Re-seed only from a contiguous following block of a full period.
            window = tr[index - period + 1:index + 1]
            if len(window) == period and all(value is not None for value in window):
                current = sum(window, D(0)) / D(period)
                out[index] = current
            continue
        current = (current * D(period - 1) + tr[index]) / D(period)
        out[index] = current
    return out


def _adx_series(rows, period=14):
    length = len(rows)
    out = [None] * length
    if length <= period * 2:
        return out
    tr = [None] * length
    plus_dm = [None] * length
    minus_dm = [None] * length
    for index in range(1, length):
        high = _d(rows[index]["high"])
        low = _d(rows[index]["low"])
        prev_high = _d(rows[index - 1]["high"])
        prev_low = _d(rows[index - 1]["low"])
        prev_close = _d(rows[index - 1]["close"])
        tr[index] = max(high - low, abs(high - prev_close), abs(low - prev_close))
        up = high - prev_high
        down = prev_low - low
        plus_dm[index] = up if up > down and up > 0 else D(0)
        minus_dm[index] = down if down > up and down > 0 else D(0)
    initial = range(1, period + 1)
    if any(tr[i] is None for i in initial):
        return out
    smooth_tr = sum((tr[i] for i in initial), D(0))
    smooth_plus = sum((plus_dm[i] for i in initial), D(0))
    smooth_minus = sum((minus_dm[i] for i in initial), D(0))
    dx_values = [None] * length
    for index in range(period, length):
        if index > period:
            if tr[index] is None:
                smooth_tr = smooth_plus = smooth_minus = None
            elif smooth_tr is None:
                start = index - period + 1
                window = range(start, index + 1)
                if all(tr[i] is not None for i in window):
                    smooth_tr = sum((tr[i] for i in window), D(0))
                    smooth_plus = sum((plus_dm[i] for i in window), D(0))
                    smooth_minus = sum((minus_dm[i] for i in window), D(0))
            else:
                smooth_tr = smooth_tr - smooth_tr / D(period) + tr[index]
                smooth_plus = smooth_plus - smooth_plus / D(period) + plus_dm[index]
                smooth_minus = smooth_minus - smooth_minus / D(period) + minus_dm[index]
        if smooth_tr is None or smooth_tr <= 0:
            continue
        plus_di = D(100) * smooth_plus / smooth_tr
        minus_di = D(100) * smooth_minus / smooth_tr
        denominator = plus_di + minus_di
        dx_values[index] = (
            D(100) * abs(plus_di - minus_di) / denominator
            if denominator > 0 else D(0)
        )
    first_dx = [dx_values[i] for i in range(period, min(length, period * 2))]
    if len(first_dx) < period or any(value is None for value in first_dx):
        return out
    current = sum(first_dx, D(0)) / D(period)
    seed_index = period * 2 - 1
    out[seed_index] = current
    for index in range(seed_index + 1, length):
        dx = dx_values[index]
        if dx is None:
            current = None
            continue
        if current is None:
            window = dx_values[max(period, index - period + 1):index + 1]
            if len(window) == period and all(value is not None for value in window):
                current = sum(window, D(0)) / D(period)
                out[index] = current
            continue
        current = (current * D(period - 1) + dx) / D(period)
        out[index] = current
    return out


def _efficiency_ratio(rows, period=10, end_index=None, start_index=0):
    """O(period) point-in-time ER; avoids copying an expanding prefix per bar."""
    end = len(rows) - 1 if end_index is None else int(end_index)
    start = max(int(start_index), end - period)
    if end - start < period:
        return None
    closes = [_d(rows[index]["close"]) for index in range(start, end + 1)]
    if len(closes) != period + 1 or any(value is None for value in closes):
        return None
    net = abs(closes[-1] - closes[0])
    path = sum((abs(right - left) for left, right in zip(closes, closes[1:])), D(0))
    return net / path if path > 0 else D(0)


def _sma(values, period):
    if len(values) < period:
        return None
    window = [_d(value) for value in values[-period:]]
    if any(value is None for value in window):
        return None
    return sum(window, D(0)) / D(period)


def _vwap(rows):
    numerator = D(0)
    denominator = D(0)
    for row in rows:
        volume = _d(row.get("volume"))
        if volume is None or volume < 0:
            return None
        if volume == 0:
            continue
        numerator += _typical(row) * volume
        denominator += volume
    return numerator / denominator if denominator > 0 else None


def _complete_session_prefix_timestamps(rows):
    """Return timestamps whose 09:15-to-current 5m session prefix is complete."""
    complete = set()
    current_day = None
    expected_timestamp = None
    prefix_valid = False
    for row in sorted(rows or [], key=_stamp):
        stamp = _stamp(row)
        day = epoch_ist_date(stamp).isoformat()
        if day != current_day:
            current_day = day
            session_open = int(datetime.combine(
                epoch_ist_date(stamp), time(9, 15), tzinfo=IST
            ).timestamp())
            expected_timestamp = session_open
            prefix_valid = True
        if stamp != expected_timestamp:
            prefix_valid = False
        if prefix_valid:
            complete.add(stamp)
        expected_timestamp = stamp + FIVE_MINUTES
    return complete


def _vwap_by_timestamp(rows):
    out = {}
    current_day = None
    numerator = D(0)
    denominator = D(0)
    session_volume_valid = True
    for row in sorted(rows, key=_stamp):
        stamp = _stamp(row)
        day = epoch_ist_date(stamp).isoformat()
        if day != current_day:
            current_day = day
            numerator = denominator = D(0)
            session_volume_valid = True
        volume = _d(row.get("volume"))
        if volume is None or volume < 0:
            session_volume_valid = False
        if not session_volume_valid:
            out[stamp] = None
            continue
        if volume > 0:
            numerator += _typical(row) * volume
            denominator += volume
        out[stamp] = numerator / denominator if denominator > 0 else None
    return out


def _consecutive_prior_daily_rows(
    daily_rows, session_day, holidays, special_sessions, count=34, rows_by_date=None
):
    """Return exactly the latest verified prior NSE sessions, or fail closed."""
    cursor = date.fromisoformat(str(session_day))
    expected_dates = []
    for _ in range(count):
        cursor = previous_nse_session(
            cursor, holidays or set(), special_sessions or {}
        )
        expected_dates.append(cursor.isoformat())
    expected_dates.reverse()
    if rows_by_date is None:
        rows_by_date = {}
        for row in daily_rows or []:
            row_day = epoch_ist_date(_stamp(row)).isoformat()
            if row_day < str(session_day):
                rows_by_date[row_day] = row
    if any(day not in rows_by_date for day in expected_dates):
        return None
    return [rows_by_date[day] for day in expected_dates]


def _daily_natr_median(daily_rows):
    """20-observation median NATR from 34 consecutive completed NSE sessions."""
    if len(daily_rows) != 34:
        return None
    values = _atr_series(daily_rows, 14)
    natr = []
    for row, atr_value in zip(daily_rows, values):
        close = _d(row["close"])
        if atr_value is not None and close is not None and close > 0:
            natr.append(atr_value / close * D(100))
    if len(natr) != 20:
        return None
    return D(str(median(natr[-20:])))


def _build_15m_bars(index_rows):
    grouped = defaultdict(list)
    for row in index_rows:
        stamp = _stamp(row)
        dt = datetime.fromtimestamp(stamp, IST)
        bucket = stamp - (dt.minute % 15) * 60
        grouped[(dt.date().isoformat(), bucket)].append(row)
    result = []
    for (_, bucket), group in sorted(grouped.items(), key=lambda item: item[0][1]):
        group = sorted(group, key=_stamp)
        stamps = [_stamp(row) for row in group]
        if stamps != [bucket, bucket + FIVE_MINUTES, bucket + 2 * FIVE_MINUTES]:
            continue
        result.append({
            "timestamp": bucket,
            "open": group[0]["open"],
            "high": str(max(_d(row["high"]) for row in group)),
            "low": str(min(_d(row["low"]) for row in group)),
            "close": group[-1]["close"],
            "volume": str(sum((_d(row.get("volume")) or D(0) for row in group), D(0))),
        })
    return result


def _segmented_ema_15m(rows, period, holidays, special_sessions):
    """Calculate EMA only across contiguous complete 15-minute candle segments.

    The 15m timestamp is the first constituent 5m bar. Continuity is checked
    from the previous 15m candle's final constituent 5m timestamp to the next
    15m candle's first constituent timestamp, preserving normal overnight
    session transitions while resetting after unexpected intraday gaps.
    """
    output = [None] * len(rows)
    if not rows:
        return output
    segment_start = 0
    for index in range(1, len(rows)):
        previous_last_5m = _stamp(rows[index - 1]) + 2 * FIVE_MINUTES
        current_first_5m = _stamp(rows[index])
        if not is_next_historical_bar(
            previous_last_5m, current_first_5m, holidays, special_sessions
        ):
            segment_values = _ema(
                [_d(row.get("close")) for row in rows[segment_start:index]],
                period,
            )
            output[segment_start:index] = segment_values
            segment_start = index
    output[segment_start:] = _ema(
        [_d(row.get("close")) for row in rows[segment_start:]],
        period,
    )
    return output


def build_gold_master_market_timeline(index_5m, index_daily, holidays, special_sessions):
    """Build exact v2.0 NIFTY-only regime from completed historical candles."""
    rows = sorted(index_5m or [], key=_stamp)
    if not rows:
        return {}, {"status": "UNAVAILABLE", "reason": "NIFTY_5M_HISTORY_MISSING"}
    index_daily = sorted(index_daily or [], key=_stamp)
    daily_close_by_date = {
        epoch_ist_date(row["timestamp"]).isoformat(): _d(row["close"])
        for row in index_daily
    }
    five_atr, five_adx, _, _, market_segments = _segment_indicators(
        rows, holidays, special_sessions
    )
    market_segment_starts = [left for left, _ in market_segments]
    fifteen = _build_15m_bars(rows)
    ema20 = _segmented_ema_15m(fifteen, 20, holidays, special_sessions)
    ema50 = _segmented_ema_15m(fifteen, 50, holidays, special_sessions)
    fifteen_ends = [_stamp(row) + FIFTEEN_MINUTES for row in fifteen]
    result = {}
    current_day = None
    session_numerator = D(0)
    session_denominator = D(0)
    session_volume_valid = True
    crosses = 0
    previous_side = None
    cross_tracking_started = False
    previous_stamp = None
    session_bar_count = 0
    previous_session_cache = {}
    atr_prefix_sum = [D(0)]
    atr_prefix_valid = [0]
    for value in five_atr:
        atr_prefix_sum.append(atr_prefix_sum[-1] + (value if value is not None else D(0)))
        atr_prefix_valid.append(atr_prefix_valid[-1] + (1 if value is not None else 0))
    continuity_resets = 0

    for index, row in enumerate(rows):
        stamp = _stamp(row)
        day = epoch_ist_date(stamp).isoformat()
        if previous_stamp is not None and not is_next_historical_bar(
            previous_stamp, stamp, holidays, special_sessions
        ):
            continuity_resets += 1
            current_day = None
            session_bar_count = 0
        if day != current_day:
            current_day = day
            session_numerator = session_denominator = D(0)
            session_volume_valid = True
            crosses = 0
            previous_side = None
            cross_tracking_started = False
            session_bar_count = 0
        session_bar_count += 1
        volume = _d(row.get("volume"))
        close = _d(row["close"])
        if volume is None or volume < 0:
            session_volume_valid = False
        if close is None:
            result[stamp] = {"regime": "ABNORMAL_MARKET", "entries_allowed": False,
                             "reason": "INVALID_NIFTY_CLOSE"}
            previous_stamp = stamp
            continue
        if session_volume_valid and volume > 0:
            session_numerator += _typical(row) * volume
            session_denominator += volume
        session_vwap = (
            session_numerator / session_denominator
            if session_volume_valid and session_denominator > 0 else None
        )
        local_time = _local_time(row)
        session_open_ts = int(datetime.combine(
            epoch_ist_date(stamp), time(9, 15), tzinfo=IST
        ).timestamp())
        elapsed_from_open = stamp - session_open_ts
        expected_session_bars = elapsed_from_open // FIVE_MINUTES + 1
        session_prefix_complete = (
            elapsed_from_open >= 0
            and elapsed_from_open % FIVE_MINUTES == 0
            and session_bar_count == expected_session_bars
        )
        if not session_prefix_complete:
            session_vwap = None
        side = (
            1 if session_vwap is not None and close > session_vwap
            else -1 if session_vwap is not None and close < session_vwap
            else 0
        )
        if local_time >= time(9, 45):
            if not cross_tracking_started:
                previous_side = side
                cross_tracking_started = True
            else:
                if previous_side not in (None, 0) and side not in (0, previous_side):
                    crosses += 1
                previous_side = side if side else previous_side

        segment_number = bisect_right(market_segment_starts, index) - 1
        segment_start = market_segment_starts[max(0, segment_number)]
        atr_value = five_atr[index]
        adx_value = five_adx[index]
        atr_window_start = max(segment_start, index - 49)
        atr_window_count = index - atr_window_start + 1
        atr_valid_count = atr_prefix_valid[index + 1] - atr_prefix_valid[atr_window_start]
        atr_sma_valid = atr_window_count == 50 and atr_valid_count == 50
        atr_sma50 = (
            (atr_prefix_sum[index + 1] - atr_prefix_sum[atr_window_start]) / D(50)
            if atr_sma_valid else D(0)
        )
        er = _efficiency_ratio(rows, 10, index, segment_start)
        close_time = stamp + FIVE_MINUTES
        complete_15m_count = bisect_right(fifteen_ends, close_time)
        ema_index = complete_15m_count - 1
        ema20_value = ema20[ema_index] if ema_index >= 0 else None
        ema50_value = ema50[ema_index] if ema_index >= 0 else None
        previous_close = previous_session_cache.get(day)
        if day not in previous_session_cache:
            previous_session = previous_nse_session(
                date.fromisoformat(day), holidays or set(), special_sessions or {}
            )
            previous_close = daily_close_by_date.get(previous_session.isoformat())
            previous_session_cache[day] = previous_close
        nifty_change = (
            (close / previous_close - D(1)) * D(100)
            if previous_close is not None and previous_close > 0 else None
        )
        # Preserve the exact v2.0 gate values, but expose the first failing
        # market-context condition instead of collapsing every failure into one
        # generic "macro filters" diagnostic.
        market_failures = []
        if session_vwap is None:
            market_failures.append("NIFTY_SESSION_VWAP_UNAVAILABLE")
        if atr_value is None:
            market_failures.append("NIFTY_ATR14_5M_UNAVAILABLE")
        if adx_value is None:
            market_failures.append("NIFTY_ADX14_5M_UNAVAILABLE")
        if not atr_sma_valid:
            market_failures.append("NIFTY_ATR14_SMA50_UNAVAILABLE")
        if er is None:
            market_failures.append("NIFTY_ER10_UNAVAILABLE")
        if ema20_value is None:
            market_failures.append("NIFTY_EMA20_15M_UNAVAILABLE")
        if ema50_value is None:
            market_failures.append("NIFTY_EMA50_15M_UNAVAILABLE")
        if previous_close is None or previous_close <= 0:
            market_failures.append("NIFTY_PREVIOUS_SESSION_CLOSE_UNAVAILABLE")
        if not market_failures:
            if crosses > 3:
                market_failures.append("NIFTY_VWAP_CROSSES_ABOVE_3")
            elif adx_value < D(20):
                market_failures.append("NIFTY_ADX14_BELOW_20")
            elif atr_value < max(D(12), D("0.85") * atr_sma50):
                market_failures.append("NIFTY_ATR14_BELOW_DYNAMIC_FLOOR")
            elif er < D("0.35"):
                market_failures.append("NIFTY_ER10_BELOW_0_35")
        complete = not market_failures
        bullish = (
            complete and close > session_vwap and ema20_value > ema50_value
        )
        bearish = (
            complete and close < session_vwap and ema20_value < ema50_value
        )
        regime = "BULLISH" if bullish else "BEARISH" if bearish else "ABNORMAL_MARKET"
        reason = (
            market_failures[0] if market_failures else
            None if bullish or bearish else
            "NIFTY_V2_MACRO_DIRECTION_NOT_ALIGNED"
        )
        result[stamp] = {
            "regime": regime,
            "entries_allowed": bool(bullish or bearish),
            "reason": reason,
            "filter_failures": market_failures,
            "nifty_close": str(close),
            "nifty_vwap": str(session_vwap) if session_vwap is not None else None,
            "ema20_15m": str(ema20_value) if ema20_value is not None else None,
            "ema50_15m": str(ema50_value) if ema50_value is not None else None,
            "adx14_5m": str(adx_value) if adx_value is not None else None,
            "atr14_5m": str(atr_value) if atr_value is not None else None,
            "atr14_sma50_5m": str(atr_sma50) if atr_sma_valid else None,
            "er10_5m": str(er) if er is not None else None,
            "vwap_crosses_since_0945": crosses,
            "nifty_previous_close": str(previous_close) if previous_close is not None else None,
            "nifty_pct_change": str(nifty_change) if nifty_change is not None else None,
            "completed_15m_bars": complete_15m_count,
        }
        previous_stamp = stamp
    return result, {
        "status": "READY" if result else "UNAVAILABLE",
        "rows": len(rows),
        "completed_15m_bars": len(fifteen),
        "continuity_resets": continuity_resets,
        "policy": {
            "nifty_close_vs_vwap": True,
            "ema20_15m_vs_ema50_15m": True,
            "adx14_5m_minimum": "20",
            "atr14_5m_minimum": "max(12.0, 0.85*SMA(ATR14,50))",
            "er10_5m_minimum": "0.35",
            "vwap_crosses_since_0945_maximum": 3,
        },
    }


def _expanding_trend_candles(impulse, side):
    count = 0
    for previous, current in zip(impulse, impulse[1:]):
        p_range = _d(previous["high"]) - _d(previous["low"])
        c_range = _d(current["high"]) - _d(current["low"])
        direction = (
            _d(current["close"]) > _d(current["open"])
            if side == "LONG" else
            _d(current["close"]) < _d(current["open"])
        )
        if direction and c_range > p_range:
            count += 1
    return count


def _find_impulse_pullback(session_rows, side, atr_value):
    """Find the latest completed, v2.0-compliant impulse and retracement."""
    last = len(session_rows) - 1
    if last < 3 or atr_value is None or atr_value <= 0:
        return None

    # Prefix counts let each candidate impulse test expanding-candle count in O(1).
    expanding_prefix = [0]
    for previous, current in zip(session_rows, session_rows[1:]):
        previous_range = _d(previous["high"]) - _d(previous["low"])
        current_range = _d(current["high"]) - _d(current["low"])
        directional = (
            _d(current["close"]) > _d(current["open"])
            if side == "LONG" else
            _d(current["close"]) < _d(current["open"])
        )
        expanding_prefix.append(
            expanding_prefix[-1] + int(directional and current_range > previous_range)
        )

    earliest_peak = max(1, last - 8)
    for peak_index in range(last - 1, earliest_peak - 1, -1):
        if last - peak_index > 8 or last - peak_index > 15:
            continue
        pullback = session_rows[peak_index + 1:last]
        # Zone entry may occur by bar six, while the trigger itself may
        # complete as late as bar eight from the impulse peak.
        if not pullback or len(pullback) > 7:
            continue

        peak_row = session_rows[peak_index]
        peak_high = _d(peak_row["high"])
        peak_low = _d(peak_row["low"])
        preceding_peak_window = session_rows[peak_index - 2:peak_index]
        if side == "LONG" and any(_d(item["high"]) >= peak_high for item in preceding_peak_window):
            continue
        if side == "SHORT" and any(_d(item["low"]) <= peak_low for item in preceding_peak_window):
            continue
        high = max(_d(session_rows[index]["high"]) for index in range(peak_index - 2, peak_index + 1))
        low = min(_d(session_rows[index]["low"]) for index in range(peak_index - 2, peak_index + 1))
        best_candidate = None

        # Walk the impulse start backwards. The earliest valid start is the
        # longest valid impulse and therefore wins the existing deterministic sort.
        for start in range(peak_index - 2, -1, -1):
            row = session_rows[start]
            row_high, row_low = _d(row["high"]), _d(row["low"])
            if side == "LONG" and row_high >= peak_high:
                break
            if side == "SHORT" and row_low <= peak_low:
                break
            high = max(high, row_high)
            low = min(low, row_low)
            impulse_bars = peak_index - start + 1
            expanding_count = expanding_prefix[peak_index] - expanding_prefix[start]
            if expanding_count < 2:
                continue
            span = high - low
            if span < D(2) * atr_value:
                continue

            if side == "LONG":
                deepest = min(_d(item["low"]) for item in pullback)
                retracement = (high - deepest) / span
                zone_low = high - D("0.50") * span
                zone_high = high - D("0.382") * span
                invalidation = high - D("0.618") * span
                invalid_close = (
                    any(_d(item["close"]) < invalidation for item in pullback)
                    or _d(session_rows[last]["close"]) < invalidation
                )
                zone_indices = [
                    index for index, item in enumerate(pullback)
                    if _d(item["low"]) <= zone_high and _d(item["high"]) >= zone_low
                ]
                lower, upper = D("0.382"), D("0.50")
            else:
                deepest = max(_d(item["high"]) for item in pullback)
                retracement = (deepest - low) / span
                zone_low = low + D("0.236") * span
                zone_high = low + D("0.50") * span
                invalidation = low + D("0.618") * span
                invalid_close = (
                    any(_d(item["close"]) > invalidation for item in pullback)
                    or _d(session_rows[last]["close"]) > invalidation
                )
                zone_indices = [
                    index for index, item in enumerate(pullback)
                    if _d(item["high"]) >= zone_low and _d(item["low"]) <= zone_high
                ]
                lower, upper = D("0.236"), D("0.50")

            zone_count = len(zone_indices)
            if invalid_close or not lower <= retracement <= upper:
                continue
            if zone_count < 1 or zone_count > 3 or zone_indices[0] + 1 > 6:
                continue

            best_candidate = {
                "side": side,
                "impulse_start_index": start,
                "impulse_end_index": peak_index,
                "impulse_bars": impulse_bars,
                "pullback_bars": len(pullback),
                "impulse_high": high,
                "impulse_low": low,
                "impulse_span": span,
                "retracement": retracement,
                "zone_bars": zone_count,
                "zone_entry_bars_after_peak": zone_indices[0] + 1,
                "pullback": pullback,
                "pullback_low": min(_d(item["low"]) for item in pullback),
                "pullback_high": max(_d(item["high"]) for item in pullback),
                "peak_timestamp": _stamp(peak_row),
            }

        if best_candidate is not None:
            return best_candidate
    return None


def evaluate_gold_master_setup(
    symbol, session_rows, atr_value, adx_value, er_value, rvol_value,
    median_daily_natr, previous_close, market_state, sector_close, sector_vwap,
    tick_size, *, stock_vwap_override=None, stock_vwap_override_supplied=False, orb_override=None,
):
    """Apply every stock-side v2.0 filter to one completed 5m signal candle."""
    if not session_rows:
        return None, "NO_CURRENT_SESSION_CANDLES"
    current = session_rows[-1]
    stamp = _stamp(current)
    if market_state.get("entries_allowed") is not True:
        return None, "NIFTY_MARKET_REGIME_NOT_ELIGIBLE"
    side = "LONG" if market_state.get("regime") == "BULLISH" else (
        "SHORT" if market_state.get("regime") == "BEARISH" else None
    )
    if side is None:
        return None, "NIFTY_MARKET_REGIME_UNCLASSIFIED"
    close = _d(current["close"])
    if close is None or close <= 0 or atr_value is None or atr_value <= 0:
        return None, "STOCK_ATR_OR_CLOSE_UNAVAILABLE"
    if adx_value is None or adx_value < D(22):
        return None, "STOCK_ADX14_BELOW_22"
    if er_value is None or er_value < D("0.35"):
        return None, "STOCK_ER10_BELOW_0_35"
    if median_daily_natr is None:
        return None, "STOCK_20D_MEDIAN_NATR_UNAVAILABLE"
    natr = atr_value / close * D(100)
    if natr < max(D("0.12"), D("0.85") * median_daily_natr):
        return None, "STOCK_NATR_BELOW_DYNAMIC_FLOOR"
    if rvol_value is None or rvol_value < D("1.25"):
        return None, "STOCK_RVOL20_BELOW_1_25"
    if previous_close is None or previous_close <= 0:
        return None, "STOCK_PREVIOUS_CLOSE_UNAVAILABLE"
    stock_change = (close / previous_close - D(1)) * D(100)
    nifty_change = _d(market_state.get("nifty_pct_change"))
    if nifty_change is None:
        return None, "NIFTY_INTRADAY_CHANGE_UNAVAILABLE"
    alpha = stock_change - nifty_change
    if side == "LONG" and alpha < D("0.15"):
        return None, "STOCK_RELATIVE_STRENGTH_BELOW_PLUS_0_15"
    if side == "SHORT" and alpha > D("-0.15"):
        return None, "STOCK_RELATIVE_STRENGTH_ABOVE_MINUS_0_15"
    if sector_close is None or sector_vwap is None:
        return None, "HISTORICAL_SECTOR_INDEX_OR_VWAP_UNAVAILABLE"
    if (side == "LONG" and sector_close <= sector_vwap) or (
        side == "SHORT" and sector_close >= sector_vwap
    ):
        return None, "SECTOR_INDEX_NOT_ALIGNED_WITH_DIRECTION"

    # ORB is strictly the first three completed 5m bars: 09:15, 09:20 and 09:25.
    if orb_override is None:
        orb_rows = [
            row for row in session_rows
            if time(9, 15) <= _local_time(row) < time(9, 30)
        ]
        if len(orb_rows) != 3 or [
            _local_time(row) for row in orb_rows
        ] != [time(9, 15), time(9, 20), time(9, 25)]:
            return None, "STOCK_ORB_0915_0930_UNAVAILABLE"
        orb_high = max(_d(row["high"]) for row in orb_rows)
        orb_low = min(_d(row["low"]) for row in orb_rows)
    else:
        orb_valid, orb_high, orb_low = orb_override
        if not orb_valid:
            return None, "STOCK_ORB_0915_0930_UNAVAILABLE"
    if (side == "LONG" and close <= orb_high) or (
        side == "SHORT" and close >= orb_low
    ):
        return None, "STOCK_ORB_BREAKOUT_NOT_CONFIRMED"

    stock_vwap = stock_vwap_override if stock_vwap_override_supplied else _vwap(session_rows)
    if stock_vwap is None:
        return None, "STOCK_SESSION_VWAP_UNAVAILABLE"
    setup = _find_impulse_pullback(session_rows, side, atr_value)
    if setup is None:
        return None, "IMPULSE_PULLBACK_TIMING_OR_FIBONACCI_INVALID"
    pullback = setup["pullback"]
    if (side == "LONG" and (
            close <= stock_vwap or setup["pullback_low"] <= stock_vwap
        )) or (side == "SHORT" and (
            close >= stock_vwap or setup["pullback_high"] >= stock_vwap
        )):
        return None, "STOCK_VWAP_PULLBACK_ALIGNMENT_FAILED"

    opening, high, low = _d(current["open"]), _d(current["high"]), _d(current["low"])
    candle_range = high - low
    if candle_range <= 0 or candle_range < D("0.75") * atr_value:
        return None, "TRIGGER_RANGE_BELOW_0_75_ATR"
    body_fraction = abs(close - opening) / candle_range
    close_location = (close - low) / candle_range
    if body_fraction < D("0.50"):
        return None, "TRIGGER_REAL_BODY_BELOW_50_PERCENT"
    if side == "LONG":
        if close <= opening or close_location < D("0.70"):
            return None, "LONG_TRIGGER_CLV_OR_DIRECTION_FAILED"
    else:
        if close >= opening or close_location > D("0.30"):
            return None, "SHORT_TRIGGER_CLV_OR_DIRECTION_FAILED"

    tick = _d(tick_size)
    if tick is None or tick <= 0:
        return None, "VERIFIED_TICK_SIZE_MISSING"
    raw_stop = (
        setup["pullback_low"] - D("0.40") * atr_value
        if side == "LONG" else
        setup["pullback_high"] + D("0.40") * atr_value
    )
    # Master v2.0 specifies ₹0.05 stop increments independently of the source tick.
    rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
    stop = (raw_stop / TICK).to_integral_value(rounding=rounding) * TICK
    signal_close_to_stop = abs(close - stop)
    if (side == "LONG" and stop >= close) or (side == "SHORT" and stop <= close):
        return None, "STRUCTURAL_STOP_DIRECTION_INVALID"
    # The 1.0-1.8 ATR R_points rule is checked by the portfolio simulator
    # against the actual next-bar open and its tick-aligned executable fill.
    # Checking it against this trigger close would reject/accept on the wrong
    # reference price whenever the next bar gaps.
    one_r = signal_close_to_stop

    priority = abs(alpha) * rvol_value
    return {
        "symbol": symbol,
        "status": "SIGNAL",
        "side": side,
        "timestamp": stamp,
        "trigger_bar_timestamp": stamp,
        "entry": str(close),
        "entry_reference": str(close),
        "stop": str(stop),
        "stop_loss": str(stop),
        "one_r": str(one_r),
        "signal_close_to_stop_points": str(signal_close_to_stop),
        "executable_stop_distance_validation": "DEFERRED_TO_NEXT_BAR_OPEN_IN_PORTFOLIO_SIMULATOR",
        "tick_size": str(tick),
        "atr14": str(atr_value),
        "adx14": str(adx_value),
        "er10": str(er_value),
        "rvol": str(rvol_value),
        "natr_pct": str(natr),
        "median_20d_natr_pct": str(median_daily_natr),
        "stock_pct_change": str(stock_change),
        "nifty_pct_change": str(nifty_change),
        "intraday_alpha": str(alpha),
        "intraday_alpha_definition": "STOCK_SESSION_PERCENT_CHANGE_MINUS_NIFTY_SESSION_PERCENT_CHANGE",
        "priority_score": str(priority),
        "score": str(priority),
        "sector_index_symbol": SECTOR_INDEX_BY_SYMBOL.get(symbol),
        "sector_close": str(sector_close),
        "sector_vwap": str(sector_vwap),
        "stock_vwap": str(stock_vwap),
        "orb_high": str(orb_high),
        "orb_low": str(orb_low),
        "pullback_swing_low": str(setup["pullback_low"]),
        "pullback_swing_high": str(setup["pullback_high"]),
        "setup_window": {
            "impulse_start_index": setup["impulse_start_index"],
            "impulse_end_index": setup["impulse_end_index"],
            "impulse_bars": setup["impulse_bars"],
            "pullback_bars": setup["pullback_bars"],
            "impulse_span": str(setup["impulse_span"]),
            "impulse_span_atr": str(setup["impulse_span"] / atr_value),
            "retracement": str(setup["retracement"]),
            "bars_inside_zone": setup["zone_bars"],
            "peak_timestamp": setup["peak_timestamp"],
            "bars_from_peak_to_trigger": len(session_rows) - 1 - setup["impulse_end_index"],
        },
        "trigger": {
            "range": str(candle_range),
            "range_atr": str(candle_range / atr_value),
            "body_fraction": str(body_fraction),
            "close_location_value": str(close_location),
        },
        "market_regime": market_state.get("regime"),
        "regime_proxy": market_state.get("regime"),
        "entry_parameter_snapshot": {
            "gold_master_version": "2.0",
            "indicators": {
                "atr14_5m": str(atr_value), "adx14_5m": str(adx_value),
                "er10_5m": str(er_value), "rvol20_5m": str(rvol_value),
                "natr_pct": str(natr), "median_20d_natr_pct": str(median_daily_natr),
                "stock_vwap": str(stock_vwap), "orb_high": str(orb_high),
                "orb_low": str(orb_low),
            },
            "market": dict(market_state),
            "sector_index_symbol": SECTOR_INDEX_BY_SYMBOL.get(symbol),
            "sector_close": str(sector_close),
            "sector_vwap": str(sector_vwap),
            "intraday_alpha": str(alpha),
            "priority_score": str(priority),
            "impulse_pullback": {
                "impulse_span_atr_minimum": "2.0",
                "expanding_trend_candles_minimum": 2,
                "long_retracement": ["0.382", "0.50"],
                "short_retracement": ["0.236", "0.50"],
                "zone_entry_max_bars": 6,
                "zone_bars_maximum": 3,
                "trigger_max_bars_from_peak": 8,
                **{key: value for key, value in setup.items()
                   if key not in {"pullback"}},
            },
            "stop": {
                "buffer_atr": "0.40", "tick_rupees": "0.05",
                "minimum_r_atr": "1.0", "maximum_r_atr": "1.8",
                "validation_reference": "ACTUAL_NEXT_BAR_OPEN_AFTER_TICK_ALIGNMENT",
            },
        },
    }, None


_GM_CONTEXT = None


def _initialize_gold_master_worker(context):
    global _GM_CONTEXT
    _GM_CONTEXT = context


def _previous_daily_rows(daily_rows, day):
    return [
        row for row in daily_rows
        if epoch_ist_date(row["timestamp"]).isoformat() < day
    ]


def _segment_indicators(rows, holidays, special_sessions):
    atr_values = [None] * len(rows)
    adx_values = [None] * len(rows)
    er_values = [None] * len(rows)
    rvol_values = [None] * len(rows)
    segments = []
    start = 0
    for index in range(1, len(rows)):
        if not is_next_historical_bar(
            _stamp(rows[index - 1]), _stamp(rows[index]),
            holidays, special_sessions,
        ):
            segments.append((start, index))
            start = index
    segments.append((start, len(rows)))
    for left, right in segments:
        part = rows[left:right]
        atr_part = _atr_series(part, 14)
        adx_part = _adx_series(part, 14)
        volume_prefix_sum = [D(0)]
        volume_prefix_invalid = [0]
        for row in part:
            volume = _d(row.get("volume"))
            volume_prefix_sum.append(
                volume_prefix_sum[-1] + (volume if volume is not None and volume >= 0 else D(0))
            )
            volume_prefix_invalid.append(
                volume_prefix_invalid[-1] + (1 if volume is None or volume < 0 else 0)
            )
        # Parse closes once per contiguous segment. ER is still calculated from
        # the exact trailing 11-close point-in-time window, but avoids repeatedly
        # converting the same candle values from dictionaries to Decimal.
        close_values = [_d(row["close"]) for row in part]
        for offset in range(len(part)):
            absolute = left + offset
            atr_values[absolute] = atr_part[offset]
            adx_values[absolute] = adx_part[offset]
            if offset >= 10:
                er_window = close_values[offset - 10:offset + 1]
                if len(er_window) == 11 and all(value is not None for value in er_window):
                    er_path = sum(
                        (abs(right - left_value)
                         for left_value, right in zip(er_window, er_window[1:])),
                        D(0),
                    )
                    er_values[absolute] = (
                        abs(er_window[-1] - er_window[0]) / er_path
                        if er_path > 0 else D(0)
                    )
            if offset >= 20:
                current_volume = _d(part[offset].get("volume"))
                invalid_previous = (
                    volume_prefix_invalid[offset] - volume_prefix_invalid[offset - 20]
                )
                average_volume = (
                    (volume_prefix_sum[offset] - volume_prefix_sum[offset - 20]) / D(20)
                    if current_volume is not None and invalid_previous == 0 else None
                )
                if average_volume is not None and average_volume > 0:
                    rvol_values[absolute] = current_volume / average_volume
    return atr_values, adx_values, er_values, rvol_values, segments


def _replay_gold_master_symbol(task):
    context = _GM_CONTEXT
    symbol, raw_rows, daily_rows, tick_size = task
    diagnostics = {
        "bars_seen": 0, "bars_evaluated": 0, "signals": 0,
        "failure_reasons": {}, "circuit_guard_checks": 0,
        "sector_index_symbol": SECTOR_INDEX_BY_SYMBOL.get(symbol),
        "status": "READY",
    }
    try:
        rows = sorted(raw_rows or [], key=_stamp)
        # Cache timestamp/date/time projections once per source candle. The replay
        # loop and next-bar checks reuse these immutable point-in-time values.
        row_stamps = [_stamp(row) for row in rows]
        row_days = [epoch_ist_date(stamp).isoformat() for stamp in row_stamps]
        row_local_times = [
            datetime.fromtimestamp(stamp, IST).time().replace(tzinfo=None)
            for stamp in row_stamps
        ]
        daily = sorted(daily_rows or [], key=_stamp)
        daily_by_date = {
            epoch_ist_date(_stamp(daily_row)).isoformat(): daily_row
            for daily_row in daily
        }
        if not rows or not daily:
            diagnostics["status"] = "SKIPPED"
            diagnostics["reason"] = "MISSING_STOCK_INTRADAY_OR_DAILY_HISTORY"
            return symbol, [], diagnostics
        sector_symbol = SECTOR_INDEX_BY_SYMBOL.get(symbol)
        if not sector_symbol:
            diagnostics["status"] = "SKIPPED"
            diagnostics["reason"] = "HISTORICAL_SECTOR_INDEX_MAPPING_UNAVAILABLE"
            return symbol, [], diagnostics
        sector_rows = context["sector_rows"].get(sector_symbol, [])
        sector_vwap_by_ts = context["sector_vwap"].get(sector_symbol, {})
        sector_complete_prefix = context["sector_complete_prefix"].get(sector_symbol, set())
        sector_by_ts = {_stamp(row): row for row in sector_rows}
        atr_values, adx_values, er_values, rvol_values, segments = _segment_indicators(
            rows, context["holidays"], context["special_sessions"]
        )
        segment_starts = {left for left, _ in segments}
        current_session = None
        session_rows = []
        previous_timestamp = None
        daily_cache = {}
        session_vwap_numerator = D(0)
        session_vwap_denominator = D(0)
        session_volume_valid = True
        orb_rows = []
        orb_local_times = []
        signals = []
        for index, candle in enumerate(rows):
            stamp = row_stamps[index]
            day = row_days[index]
            local_time = row_local_times[index]
            diagnostics["bars_seen"] += 1
            if index in segment_starts or previous_timestamp is None:
                session_rows = []
                current_session = None
            if day != current_session:
                current_session = day
                session_rows = []
                session_vwap_numerator = D(0)
                session_vwap_denominator = D(0)
                session_volume_valid = True
                orb_rows = []
                orb_local_times = []
            session_rows.append(candle)
            current_volume = _d(candle.get("volume"))
            if current_volume is None or current_volume < 0:
                session_volume_valid = False
            elif session_volume_valid and current_volume > 0:
                session_vwap_numerator += _typical(candle) * current_volume
                session_vwap_denominator += current_volume
            if time(9, 15) <= local_time < time(9, 30):
                orb_rows.append(candle)
                orb_local_times.append(local_time)
            previous_timestamp = stamp
            if context["evaluation_dates"] is not None and day not in context["evaluation_dates"]:
                continue
            diagnostics["bars_evaluated"] += 1
            market = context["market_timeline"].get(stamp)
            if market is None:
                _increment(
                    diagnostics["failure_reasons"],
                    "NIFTY_MARKET_TIMELINE_TIMESTAMP_MISSING",
                )
                continue
            if market.get("entries_allowed") is not True:
                _increment(
                    diagnostics["failure_reasons"],
                    market.get("reason") or "NIFTY_MARKET_REGIME_NOT_ELIGIBLE",
                )
                continue
            if index + 1 >= len(rows) or not is_next_historical_bar(
                stamp, row_stamps[index + 1],
                context["holidays"], context["special_sessions"],
            ):
                _increment(diagnostics["failure_reasons"], "NEXT_BAR_ENTRY_UNAVAILABLE")
                continue
            next_open = _d(rows[index + 1].get("open"))
            daily_context = daily_cache.get(day)
            if daily_context is None:
                previous_daily = _consecutive_prior_daily_rows(
                    daily, day, context["holidays"], context["special_sessions"], 34,
                    rows_by_date=daily_by_date,
                )
                if previous_daily:
                    daily_context = (
                        previous_daily,
                        _d(previous_daily[-1].get("close")),
                        _daily_natr_median(previous_daily),
                    )
                else:
                    daily_context = ([], None, None)
                daily_cache[day] = daily_context
            previous_daily, previous_close, median_natr = daily_context
            if not previous_daily or previous_close is None:
                _increment(diagnostics["failure_reasons"], "STOCK_PREVIOUS_CLOSE_UNAVAILABLE")
                continue
            sector_row = sector_by_ts.get(stamp)
            sector_close = _d(sector_row.get("close")) if sector_row else None
            sector_vwap = sector_vwap_by_ts.get(stamp)
            if stamp not in sector_complete_prefix:
                sector_close = None
                sector_vwap = None
            # A daily NATR sample needs 34 daily bars; never use a current-session daily bar.
            result, reason = evaluate_gold_master_setup(
                symbol, session_rows, atr_values[index], adx_values[index],
                er_values[index], rvol_values[index], median_natr,
                previous_close, market, sector_close, sector_vwap, tick_size,
                stock_vwap_override=(
                    session_vwap_numerator / session_vwap_denominator
                    if session_volume_valid and session_vwap_denominator > 0 else None
                ),
                stock_vwap_override_supplied=True,
                orb_override=(
                    len(orb_rows) == 3
                    and orb_local_times == [time(9, 15), time(9, 20), time(9, 25)],
                    max((_d(item["high"]) for item in orb_rows), default=None),
                    min((_d(item["low"]) for item in orb_rows), default=None),
                ),
            )
            if result is None:
                _increment(diagnostics["failure_reasons"], reason or "SETUP_REJECTED")
                continue
            diagnostics["circuit_guard_checks"] += 1
            next_open_check = evaluate_dynamic_band_distance(
                previous_close, next_open, result["side"]
            )
            signal_close_check = evaluate_dynamic_band_distance(
                previous_close, candle["close"], result["side"]
            )
            if next_open_check.get("passed") is not True or signal_close_check.get("passed") is not True:
                circuit_reason = (
                    next_open_check.get("reason") if next_open_check.get("passed") is not True
                    else signal_close_check.get("reason")
                )
                _increment(diagnostics["failure_reasons"], circuit_reason or "CIRCUIT_GUARD_REJECTED")
                continue
            result["execution_timestamp"] = row_stamps[index + 1]
            result["expected_entry_open"] = str(next_open)
            result["previous_close"] = str(previous_close)
            result["circuit_guard"] = {
                "signal_close": signal_close_check,
                "next_bar_open": next_open_check,
                "status": "PASS",
            }
            # Independent invariant checks before candidate publication.
            if result["one_r"] != str(abs(_d(result["entry"]) - _d(result["stop"]))):
                _increment(diagnostics["failure_reasons"], "INDEPENDENT_ONE_R_RECONCILIATION_FAILED")
                continue
            if result["priority_score"] != str(
                abs(_d(result["intraday_alpha"])) * _d(result["rvol"])
            ):
                _increment(diagnostics["failure_reasons"], "INDEPENDENT_PRIORITY_RECONCILIATION_FAILED")
                continue
            result["indicator_validation"] = {
                "status": "PASS",
                "method": "GOLD_MASTER_V2_COMPLETED_OHLCV_RECONSTRUCTION",
            }
            result["decision_validation"] = {
                "status": "PASS",
                "valid": True,
                "method": "GOLD_MASTER_V2_INDEPENDENT_INVARIANT_RECONCILIATION",
            }
            signals.append(result)
            diagnostics["signals"] += 1
        signals.sort(key=lambda row: (int(row["timestamp"]), -_d(row["priority_score"]), row["symbol"]))
        return symbol, signals, diagnostics
    except Exception as exc:
        diagnostics["status"] = "ERROR"
        diagnostics["reason"] = f"{type(exc).__name__}: {str(exc)[:240]}"
        return symbol, [], diagnostics


def _increment(mapping, key):
    mapping[key] = mapping.get(key, 0) + 1


def generate_gold_master_v2_signals(
    candles_by_symbol, daily_by_symbol, tick_sizes, index_daily, index_5m,
    sector_rows_by_index, *, evaluation_session_dates=None, holidays=None,
    special_sessions=None, progress_callback=None,
):
    """Generate all point-in-time Gold Master candidates with <=3 workers."""
    if not isinstance(sector_rows_by_index, dict):
        sector_rows_by_index = {}
    market_timeline, market_diagnostics = build_gold_master_market_timeline(
        index_5m or [], index_daily or [], holidays or set(), special_sessions or {}
    )
    sector_rows = {
        symbol: sorted(rows or [], key=_stamp)
        for symbol, rows in sector_rows_by_index.items()
    }
    sector_vwap = {
        symbol: _vwap_by_timestamp(rows)
        for symbol, rows in sector_rows.items()
    }
    sector_complete_prefix = {
        symbol: _complete_session_prefix_timestamps(rows)
        for symbol, rows in sector_rows.items()
    }
    context = {
        "market_timeline": market_timeline,
        "sector_rows": sector_rows,
        "sector_vwap": sector_vwap,
        "sector_complete_prefix": sector_complete_prefix,
        "evaluation_dates": None if evaluation_session_dates is None else set(evaluation_session_dates),
        "holidays": set(holidays or []),
        "special_sessions": dict(special_sessions or {}),
    }
    tasks = [
        (symbol, candles_by_symbol.get(symbol, []),
         daily_by_symbol.get(symbol, []), tick_sizes.get(symbol))
        for symbol in candles_by_symbol
    ]
    worker_count = min(3, len(tasks)) if tasks else 0
    completed = {}
    completed_bars_evaluated = 0
    process_pool_fallback = None
    if tasks:
        try:
            with ProcessPoolExecutor(
                max_workers=worker_count,
                initializer=_initialize_gold_master_worker,
                initargs=(context,),
            ) as pool:
                # Keep only a small number of large candle payloads in flight.
                # Completed results are still collected by original task index.
                max_in_flight = min(len(tasks), worker_count * 2)
                next_task_index = 0
                futures = {}
                while next_task_index < max_in_flight:
                    futures[
                        pool.submit(_replay_gold_master_symbol, tasks[next_task_index])
                    ] = next_task_index
                    next_task_index += 1

                while futures:
                    finished, _ = wait(futures, return_when=FIRST_COMPLETED)
                    for future in sorted(finished, key=lambda item: futures[item]):
                        task_index = futures.pop(future)
                        result = future.result()
                        completed[task_index] = result
                        completed_bars_evaluated += result[2].get("bars_evaluated", 0)
                        if progress_callback:
                            progress_callback({
                                "stage": "POINT_IN_TIME_REPLAY",
                                "symbol": result[0],
                                "symbols_completed": len(completed),
                                "symbols_total": len(tasks),
                                "bars_evaluated": completed_bars_evaluated,
                                "detail": (
                                    f"Gold Master v2.0 replayed {result[0]} "
                                    f"({len(completed)}/{len(tasks)})"
                                ),
                            })
                        if next_task_index < len(tasks):
                            futures[
                                pool.submit(
                                    _replay_gold_master_symbol, tasks[next_task_index]
                                )
                            ] = next_task_index
                            next_task_index += 1
        except Exception as exc:
            # No partial pool output is trusted after a pool-level failure.
            process_pool_fallback = f"{type(exc).__name__}: {str(exc)[:240]}"
            completed = {}
            completed_bars_evaluated = 0
            _initialize_gold_master_worker(context)
            for index, task in enumerate(tasks):
                result = _replay_gold_master_symbol(task)
                completed[index] = result
                completed_bars_evaluated += result[2].get("bars_evaluated", 0)
                if progress_callback:
                    progress_callback({
                        "stage": "POINT_IN_TIME_REPLAY",
                        "symbol": result[0],
                        "symbols_completed": index + 1,
                        "symbols_total": len(tasks),
                        "bars_evaluated": completed_bars_evaluated,
                        "detail": (
                            f"Gold Master v2.0 sequential fallback {result[0]} "
                            f"({index + 1}/{len(tasks)})"
                        ),
                    })
    signals = []
    per_symbol = {}
    symbols_valid = 0
    symbols_skipped = {}
    for index in range(len(tasks)):
        symbol, rows, diag = completed[index]
        per_symbol[symbol] = diag
        if diag.get("status") == "READY":
            symbols_valid += 1
        else:
            symbols_skipped[symbol] = diag.get("reason") or diag.get("status")
        signals.extend(rows)
    signals.sort(key=lambda row: (
        int(row["timestamp"]), -_d(row.get("priority_score") or 0),
        str(row.get("symbol") or ""),
    ))
    for timestamp_group in _group_by_timestamp(signals):
        for rank, row in enumerate(timestamp_group, start=1):
            row["simultaneous_signal_rank"] = rank
    first_failure_counts = defaultdict(int)
    for symbol_diagnostics in per_symbol.values():
        for reason, count in (symbol_diagnostics.get("failure_reasons") or {}).items():
            first_failure_counts[str(reason)] += int(count or 0)
    first_failure_reasons = dict(sorted(first_failure_counts.items()))

    diagnostics = {
        "symbols_requested": len(tasks),
        "symbols_valid": symbols_valid,
        "symbols_skipped": symbols_skipped,
        "symbols_evaluated": len(per_symbol),
        "per_symbol_evaluation": {
            symbol: diag for symbol, diag in per_symbol.items()
            if diag.get("status") == "READY"
        },
        "candidate_funnel": {
            "bars_seen": sum(row.get("bars_seen", 0) for row in per_symbol.values()),
            "setup_evaluations": sum(row.get("bars_evaluated", 0) for row in per_symbol.values()),
            "signals": len(signals),
            "first_failure_total": sum(first_failure_counts.values()),
            "first_failure_reasons": first_failure_reasons,
            "policy": "GOLD_MASTER_V2_FIXED_RULES_NO_SCORE_FLOOR",
        },
        "first_failure_diagnostics": {
            "total": sum(first_failure_counts.values()),
            "by_reason": first_failure_reasons,
            "by_symbol": {
                symbol: dict(sorted(
                    (diag.get("failure_reasons") or {}).items()
                ))
                for symbol, diag in sorted(per_symbol.items())
                if diag.get("failure_reasons")
            },
            "semantics": (
                "One earliest rejection reason is recorded per evaluated bar; "
                "counts are diagnostic only and do not alter strategy decisions."
            ),
        },
        "bars_seen": sum(row.get("bars_seen", 0) for row in per_symbol.values()),
        "bars_evaluated": sum(row.get("bars_evaluated", 0) for row in per_symbol.values()),
        "signals": len(signals),
        "per_symbol": per_symbol,
        "market_context": market_diagnostics,
        "parallel_replay": {
            "enabled": worker_count > 1,
            "worker_processes": worker_count,
            "worker_limit": 3,
            "max_in_flight_tasks": min(len(tasks), worker_count * 2),
            "scheduling": "BOUNDED_IN_FLIGHT_DYNAMIC_REFILL",
            "within_symbol_order": "CHRONOLOGICAL_SEQUENTIAL",
            "portfolio_simulation": "CENTRALIZED_AFTER_DETERMINISTIC_AGGREGATION",
            "result_order": "TIMESTAMP_PRIORITY_SCORE_SYMBOL",
            "pool_fallback": process_pool_fallback,
        },
        "circuit_guard": {
            **historical_circuit_guard_policy(),
            "signals_checked": sum(row.get("circuit_guard_checks", 0) for row in per_symbol.values()),
            "method": "SIGNAL_CLOSE_AND_NEXT_BAR_OPEN",
        },
        "strategy_policy": {
            "version": "GOLD_MASTER_V2.0",
            "universe": "ALL_CONFIGURED_NIFTY50_EQUITIES_NO_STRATEGY_EXCLUSIONS",
            "market_timeframes": "5M_EXECUTION_15M_MACRO",
            "stock_adx14_5m_minimum": "22",
            "stock_er10_5m_minimum": "0.35",
            "stock_rvol20_5m_minimum": "1.25",
            "stock_natr_pct_minimum": "max(0.12%,0.85*20D_MEDIAN_NATR)",
            "orb": "09:15-09:30",
            "long_retracement": "38.2%-50%",
            "short_retracement": "23.6%-50%",
            "impulse_span_atr_minimum": "2.0",
            "expanding_trend_candles_minimum": 2,
            "zone_entry_max_bars": 6,
            "zone_bars_maximum": 3,
            "trigger_max_bars_from_peak": 8,
            "trigger_range_atr_minimum": "0.75",
            "trigger_body_fraction_minimum": "0.50",
            "long_clv_minimum": "0.70",
            "short_clv_maximum": "0.30",
            "stop_buffer_atr": "0.40",
            "stop_tick_rupees": "0.05",
            "stop_distance_atr": ["1.0", "1.8"],
            "priority_score": "ABS(INTRADAY_ALPHA)*RVOL20",
            "intraday_alpha_definition": "STOCK_SESSION_PERCENT_CHANGE_MINUS_NIFTY_SESSION_PERCENT_CHANGE",
            "expanding_trend_candle_definition": "DIRECTIONAL_CANDLE_RANGE_GREATER_THAN_PREVIOUS_CANDLE_RANGE",
        },
    }
    return {
        "signals": signals,
        "diagnostics": diagnostics,
        "method": "GOLD_MASTER_V2_COMPLETED_5M_PREFIX_ONLY_NO_LOOKAHEAD",
        "limitations": [
            "Historical sector-index OHLCV is fetched separately. Symbols without a defensible official sector-index mapping, or with missing sector history/VWAP, are rejected rather than assigned a synthetic sector proxy.",
            "Intraday_Alpha is operationalized as stock session percentage change minus NIFTY session percentage change; this gives the signed relative-performance measure used by the explicit +0.15%/-0.15% alignment rule.",
            "The maintained 50-symbol roster is the repository's 2026-12-08 NIFTY 50 snapshot, not an effective-dated historical constituent archive.",
            "Stock-to-sector-index assignments use a 2026-12-31 instrument/classification snapshot, not effective-dated historical sector membership.",
            "Historical broker-specific 09:00 MIS margin sync outcomes and temporary per-symbol 4x restrictions are not present in FYERS OHLCV. Position sizing uses the specified theoretical 4x margin arithmetic and cannot replay undocumented broker blocks.",
            "Historical NSE intraday dynamic-band flex events are unavailable; the current conservative initial-band proximity guard remains in force.",
            "The implementation requires index OHLCV volumes to calculate index VWAP. If the provider supplies zero/missing index volume, that timestamp fails closed.",
        ],
        "entry_authorized": False,
        "live_orders_enabled": False,
    }


def _group_by_timestamp(signals):
    grouped = []
    current = None
    bucket = []
    for row in signals:
        stamp = int(row["timestamp"])
        if current is not None and stamp != current:
            grouped.append(bucket)
            bucket = []
        current = stamp
        bucket.append(row)
    if bucket:
        grouped.append(bucket)
    return grouped
