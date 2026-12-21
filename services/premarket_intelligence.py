"""Pre-market research from completed FYERS daily candles; never authorizes entries."""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from services.market_data import WATCHLIST, MarketDataUnavailable
from services.fyers_history import fetch_history
from services.exchange_calendar import load_nse_holidays, is_nse_trading_day

_IST = ZoneInfo("Asia/Kolkata")
_log = logging.getLogger("tradingpartner.premarket")
_lock = threading.RLock()
_stop = threading.Event()
_trigger = threading.Event()
_thread = None
_state = {
    "enabled": True,
    "status": "WAITING_FOR_PREMARKET_WINDOW",
    "scheduled_time": "08:30",
    "last_run_at": None,
    "session_date": None,
    "attempted_session_date": None,
    "run_type": None,
    "completed": 0,
    "total": len(WATCHLIST),
    "results": [],
    "reason": "Daily research runs from 08:30 IST using completed FYERS daily candles.",
    "source": "FYERS_HISTORICAL",
    "entry_authorized": False,
    "live_orders_enabled": False,
}


def _fetch_daily_history(symbol: str):
    attempts = 0
    while True:
        try:
            return fetch_history(symbol, "D", 35)
        except MarketDataUnavailable as exc:
            if "local request budget is occupied" not in str(exc).lower() or attempts >= 18:
                raise
            attempts += 1
            if _stop.wait(5):
                raise MarketDataUnavailable("Pre-market worker stopped during REST budget wait.")


def _completed_daily(symbol: str, today):
    candles = _fetch_daily_history(symbol)
    completed = []
    for row in candles:
        stamp = datetime.fromtimestamp(float(row["timestamp"]), _IST).date()
        if stamp < today:
            completed.append(row)
    completed.sort(key=lambda x: x["timestamp"])
    return completed


def _market_context(today):
    context = {}
    for symbol, label in (("NSE:NIFTY50-INDEX", "nifty50"), ("NSE:INDIAVIX-INDEX", "india_vix")):
        try:
            candles = _completed_daily(symbol, today)
            if len(candles) < 2:
                raise ValueError("INSUFFICIENT_COMPLETED_DAILY_HISTORY")
            closes = [float(x["close"]) for x in candles]
            item = {"status": "READY", "last_close": round(closes[-1], 2),
                    "data_as_of": datetime.fromtimestamp(float(candles[-1]["timestamp"]), _IST).date().isoformat()}
            if label == "nifty50" and len(closes) >= 21:
                item["change_5d_pct"] = round((closes[-1] / closes[-6] - 1) * 100, 2)
                item["change_20d_pct"] = round((closes[-1] / closes[-21] - 1) * 100, 2)
                item["bias"] = ("BULLISH" if item["change_5d_pct"] > 0 and item["change_20d_pct"] > 0
                                else "BEARISH" if item["change_5d_pct"] < 0 and item["change_20d_pct"] < 0
                                else "MIXED")
            elif label == "india_vix" and len(closes) >= 2:
                item["change_1d_pct"] = round((closes[-1] / closes[-2] - 1) * 100, 2)
            context[label] = item
        except (MarketDataUnavailable, ValueError, KeyError, TypeError, ZeroDivisionError) as exc:
            context[label] = {"status": "UNAVAILABLE", "reason": str(exc)[:120]}
    return context


def _daily_metrics(symbol: str, today):
    completed = _completed_daily(symbol, today)
    if len(completed) < 21:
        raise ValueError("INSUFFICIENT_COMPLETED_DAILY_HISTORY")
    closes = [float(x["close"]) for x in completed]
    highs = [float(x["high"]) for x in completed]
    lows = [float(x["low"]) for x in completed]
    volumes = [float(x["volume"]) for x in completed]
    if any(x <= 0 for x in closes) or any(x <= 0 for x in highs + lows):
        raise ValueError("INVALID_DAILY_CANDLE_VALUES")
    previous_close = closes[-1]
    change_5d = (previous_close / closes[-6] - 1) * 100
    change_20d = (previous_close / closes[-21] - 1) * 100
    true_ranges = []
    for i in range(max(1, len(completed) - 14), len(completed)):
        high, low = highs[i], lows[i]
        prior = closes[i - 1]
        true_ranges.append(max(high - low, abs(high - prior), abs(low - prior)))
    atr14 = sum(true_ranges) / len(true_ranges)
    avg_volume20 = sum(volumes[-20:]) / 20
    volume_ratio = volumes[-1] / avg_volume20 if avg_volume20 > 0 else None
    if change_5d > 0.35 and change_20d > 0.75:
        bias = "BULLISH"
        rationale = "Positive 5-session and 20-session price momentum."
    elif change_5d < -0.35 and change_20d < -0.75:
        bias = "BEARISH"
        rationale = "Negative 5-session and 20-session price momentum."
    else:
        bias = "MIXED"
        rationale = "Short- and medium-term momentum is mixed or near neutral."
    return {
        "symbol": symbol,
        "status": "READY",
        "bias": bias,
        "previous_close": round(previous_close, 2),
        "change_5d_pct": round(change_5d, 2),
        "change_20d_pct": round(change_20d, 2),
        "atr14": round(atr14, 2),
        "atr14_pct": round(atr14 / previous_close * 100, 2),
        "average_volume20": round(avg_volume20),
        "last_session_volume": round(volumes[-1]),
        "volume_ratio": round(volume_ratio, 2) if volume_ratio is not None else None,
        "high_20d": round(max(highs[-20:]), 2),
        "low_20d": round(min(lows[-20:]), 2),
        "reference_upper": round(previous_close + atr14, 2),
        "reference_lower": round(max(0, previous_close - atr14), 2),
        "gap_status": "WAITING_FOR_VERIFIED_PREOPEN_PRICE",
        "rationale": rationale,
        "data_as_of": datetime.fromtimestamp(float(completed[-1]["timestamp"]), _IST).date().isoformat(),
    }


def run_premarket_analysis(*, now=None, run_reason=None):
    moment = now or datetime.now(_IST)
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    local = moment.astimezone(_IST)
    today = local.date()
    if run_reason is None:
        run_reason = "LATE_START" if (local.hour, local.minute) >= (9, 15) else "SCHEDULED"
    with _lock:
        _state.update(status="RUNNING", last_run_at=local.isoformat(),
                      session_date=today.isoformat(), run_type=run_reason,
                      completed=0, results=[],
                      reason="Calculating reference levels from completed FYERS daily candles.",
                      market_context={})
    results = []
    for symbol, fyers_symbol in WATCHLIST.items():
        if _stop.is_set():
            break
        try:
            row = _daily_metrics(symbol, today)
            row["fyers_symbol"] = fyers_symbol
        except (MarketDataUnavailable, ValueError, KeyError, TypeError, ZeroDivisionError) as exc:
            row = {"symbol": symbol, "fyers_symbol": fyers_symbol,
                   "status": "UNAVAILABLE", "bias": "UNKNOWN",
                   "gap_status": "WAITING_FOR_VERIFIED_PREOPEN_PRICE",
                   "rationale": str(exc)[:160]}
        results.append(row)
        with _lock:
            _state.update(completed=len(results), results=list(results))
    ready = sum(1 for row in results if row["status"] == "READY")
    market_context = _market_context(today)
    with _lock:
        _state.update(
            status="COMPLETE" if len(results) == len(WATCHLIST) and ready == len(WATCHLIST) else
                   ("PARTIAL" if ready else "UNAVAILABLE"),
            completed=len(results), total=len(WATCHLIST), results=list(results),
            market_context=market_context,
            reason=f"{ready}/{len(WATCHLIST)} instruments analysed from completed daily candles. "
                   "Gap direction awaits a verified pre-open price; no entries are authorized.",
            entry_authorized=False, live_orders_enabled=False,
        )
        return snapshot()


def snapshot():
    with _lock:
        result = dict(_state)
        result["results"] = [dict(row) for row in _state["results"]]
    result["worker_alive"] = bool(_thread and _thread.is_alive())
    return result


def _automatic_run_reason(now, calendar, attempted_session_date):
    """Return the automatic run type once today's verified NSE session is due."""
    if not calendar.get("available"):
        return None
    if not is_nse_trading_day(now.date(), calendar.get("holidays", set())):
        return None
    if (now.hour, now.minute) < (8, 30):
        return None
    if attempted_session_date == now.date().isoformat():
        return None
    return "SCHEDULED" if (now.hour, now.minute) < (9, 15) else "LATE_START"


def request_premarket_run():
    with _lock:
        if _state.get("status") in {"RUNNING", "QUEUED"}:
            return snapshot()
        _state.update(status="QUEUED", reason="Pre-market analysis queued; using completed FYERS daily candles.")
        _trigger.set()
        return snapshot()


def _worker():
    _log.info("Pre-market intelligence worker started; schedule=08:30 IST.")
    while not _stop.is_set():
        now = datetime.now(_IST)
        if _trigger.is_set():
            _trigger.clear()
            with _lock:
                _state["attempted_session_date"] = now.date().isoformat()
            try:
                run_premarket_analysis(now=now, run_reason="MANUAL_REFRESH")
            except Exception:
                _log.exception("Pre-market research run failed")
                with _lock:
                    _state.update(status="ERROR", reason="Research run failed; see local application logs.")
        else:
            calendar = load_nse_holidays()
            with _lock:
                attempted = _state.get("attempted_session_date")
            run_reason = _automatic_run_reason(now, calendar, attempted)
            if run_reason:
                # Record the attempt before making provider calls. A failed or
                # unavailable FYERS response must not trigger a REST retry loop.
                with _lock:
                    _state["attempted_session_date"] = now.date().isoformat()
                try:
                    run_premarket_analysis(now=now, run_reason=run_reason)
                except Exception:
                    _log.exception("Automatic pre-market research run failed")
                    with _lock:
                        _state.update(status="ERROR", reason="Scheduled research run failed; see local application logs.")
        _stop.wait(5)


def start_premarket_worker():
    global _thread
    with _lock:
        if _thread and _thread.is_alive():
            return snapshot()
        _stop.clear()
        _thread = threading.Thread(target=_worker, name="TradingPartnerPreMarket", daemon=True)
        _thread.start()
    return snapshot()


def stop_premarket_worker():
    _stop.set()
    _trigger.set()
    with _lock:
        thread = _thread
    if thread and thread.is_alive():
        # A pre-market cycle can be inside one synchronous FYERS history call.
        # The REST caller has a 25-second deadline, so an 8-second join reports
        # a false shutdown timeout while that bounded request is unwinding.
        # Match the preload worker's grace period before reporting it alive.
        thread.join(timeout=30.0)
    return snapshot()
