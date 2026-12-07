"""Chronological, research-only audit for setup patterns between scheduled scans.

This module never opens paper positions. Historical market regime, live spread/depth,
relative strength, and historical portfolio state are intentionally not inferred.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from threading import RLock, Thread
from time import sleep
from zoneinfo import ZoneInfo

from core.time_utils import epoch_datetime, epoch_ist_date, normalize_epoch_seconds
from services.fyers_history import fetch_history, fetch_strategy_history
from services.market_data import MarketDataUnavailable, WATCHLIST
from services.session_guard import session_policy
from services.strategy_engine import aggregate_15m, evaluate_setup
from services.scan_validation import validate_candles

IST = ZoneInfo("Asia/Kolkata")
_LOCK = RLock()
_JOB = {"status": "NOT_RUN", "job_id": None, "started_at": None,
        "completed_at": None, "symbols_total": 0, "symbols_done": 0,
        "results": [], "potential_setups": [], "failures": [],
        "entry_authorized": False, "live_orders_enabled": False, "journal_persisted": False}


def snapshot():
    with _LOCK:
        return {**_JOB, "results": list(_JOB["results"]),
                "potential_setups": list(_JOB["potential_setups"]),
                "failures": list(_JOB["failures"]),
                "entry_authorized": False, "live_orders_enabled": False}


def _daily_context(daily, target_day):
    completed = [x for x in daily if epoch_ist_date(x["timestamp"]) < target_day]
    if len(completed) < 20:
        raise ValueError("INSUFFICIENT_COMPLETED_DAILY_HISTORY")
    recent = completed[-14:]
    adr = sum(float(x["high"]) - float(x["low"]) for x in recent) / len(recent)
    previous = completed[-1]
    return adr, [float(previous["high"]), float(previous["low"])]


def replay_symbol(symbol, daily, m5, *, tick_size, now=None):
    """Replay every completed current-session 5m close without future bars."""
    moment = now or datetime.now(timezone.utc)
    local_day = moment.astimezone(IST).date()
    daily = sorted((dict(x) for x in daily), key=lambda x: x["timestamp"])
    m5 = sorted((dict(x) for x in m5
                 if epoch_ist_date(x["timestamp"]) <= local_day
                 and epoch_datetime(x["timestamp"]) + timedelta(minutes=5) <= moment),
                key=lambda x: x["timestamp"])
    if not validate_candles(daily)["valid"]:
        raise ValueError("DAILY_CANDLE_INTEGRITY_FAILED")
    if not validate_candles(m5, interval_seconds=300)["valid"]:
        raise ValueError("INTRADAY_CANDLE_INTEGRITY_FAILED")
    available_days = [epoch_ist_date(x["timestamp"]) for x in m5]
    if local_day not in available_days:
        raise ValueError("NO_CURRENT_SESSION_5M_CANDLES")
    # Never silently audit yesterday (or another cached session) as today's missed trades.
    target_day = local_day
    daily = [x for x in daily if epoch_ist_date(x["timestamp"]) < target_day]
    if len(daily) < 20:
        raise ValueError("INSUFFICIENT_COMPLETED_DAILY_HISTORY")
    session_rows = [x for x in m5 if epoch_ist_date(x["timestamp"]) == target_day]
    if not session_rows:
        raise ValueError("NO_COMPLETED_SESSION_5M_CANDLES")
    adr_abs, obstacles = _daily_context(daily, target_day)
    found = []
    evaluated = 0
    decision_reasons = {}
    skipped_reasons = {}
    for index, candle in enumerate(session_rows):
        cutoff = normalize_epoch_seconds(candle["timestamp"])
        prefix = [x for x in m5 if normalize_epoch_seconds(x["timestamp"]) <= cutoff]
        prefix15 = aggregate_15m(prefix)
        session_prefix = [x for x in prefix if epoch_ist_date(x["timestamp"]) == target_day]
        if len(prefix) < 40 or len(prefix15) < 30 or len(session_prefix) < 5:
            skipped_reasons["INDICATOR_WARMUP_OR_MINIMUM_SESSION_BARS"] = skipped_reasons.get("INDICATOR_WARMUP_OR_MINIMUM_SESSION_BARS", 0) + 1
            continue
        if not validate_candles(session_prefix, interval_seconds=300, require_contiguous=True)["valid"]:
            skipped_reasons["SESSION_CANDLE_GAP_OR_INTEGRITY"] = skipped_reasons.get("SESSION_CANDLE_GAP_OR_INTEGRITY", 0) + 1
            continue
        evaluated += 1
        highs = [float(x["high"]) for x in session_prefix]
        lows = [float(x["low"]) for x in session_prefix]
        args = {
            "tick_size": str(tick_size),
            "obstacles": obstacles + [max(highs), min(lows)],
            "adr_abs": str(adr_abs),
            "day_range": str(max(highs) - min(lows)),
            "relative_strength": "50",
            "liquidity": "50",
            "minimum_score": 75,
            "session_candles": session_prefix,
            "time_of_day_rvol": None,
            "day_open": session_prefix[0]["open"],
            "spread_pct": ".08",
        }
        decision = evaluate_setup(symbol, prefix, prefix15, **args)
        if decision.get("status") != "SIGNAL":
            reason = str(decision.get("reason") or decision.get("status") or "UNCLASSIFIED_REJECTION")
            decision_reasons[reason] = decision_reasons.get(reason, 0) + 1
            continue
        close_time = epoch_datetime(candle["timestamp"]) + timedelta(minutes=5)
        clock = session_policy(close_time)
        found.append({
            "symbol": symbol,
            "side": decision.get("side"),
            "score": decision.get("score"),
            "trigger_bar_timestamp": decision.get("trigger_bar_timestamp"),
            "trigger_bar_close": close_time.isoformat(),
            "entry_reference": decision.get("entry_reference"),
            "stop_loss": decision.get("stop_loss"),
            "target_price": decision.get("target_price"),
            "runway_r": decision.get("runway_r"),
            "clock_entry_window_open": bool(clock.get("new_entries_allowed_by_clock")),
            "classification": "CLOCK_ELIGIBLE_PATTERN_ONLY" if clock.get("new_entries_allowed_by_clock")
                              else "OUTSIDE_ENTRY_WINDOW",
            "reason": "Historical market regime, live spread/depth, ranking and portfolio risk were not replayed; this is not a confirmed missed paper trade.",
        })
    return {"symbol": symbol, "session_date": target_day.isoformat(),
            "bars_evaluated": evaluated, "session_bars": len(session_rows),
            "decision_reasons": dict(sorted(decision_reasons.items(), key=lambda item: (-item[1], item[0]))),
            "skipped_bars": sum(skipped_reasons.values()),
            "skipped_reasons": dict(sorted(skipped_reasons.items(), key=lambda item: (-item[1], item[0]))),
            "coverage_status": "EVALUATED" if evaluated else "NO_BARS_EVALUATED",
            "potential_setup_count": len(found),
            "potential_setups": found}


def _run_job(job_id, symbols):
    started = datetime.now(IST).isoformat()
    with _LOCK:
        _JOB.update({"status": "RUNNING", "job_id": job_id, "started_at": started,
                     "completed_at": None, "symbols_total": len(symbols),
                     "symbols_done": 0, "results": [], "potential_setups": [],
                     "failures": [], "entry_authorized": False, "live_orders_enabled": False, "journal_persisted": False})
    try:
        from services.scanner import load_instrument_tick_sizes
        master = load_instrument_tick_sizes()
        if not master.get("valid"):
            raise ValueError("INSTRUMENT_MASTER_INVALID")
    except Exception as exc:
        with _LOCK:
            _JOB["status"] = "ERROR"
            _JOB["failures"] = [{"reason": str(exc)[:220] or "INSTRUMENT_MASTER_UNAVAILABLE"}]
            _JOB["completed_at"] = datetime.now(IST).isoformat()
        return
    for index, symbol in enumerate(symbols):
        try:
            if symbol not in master.get("tick_sizes", {}):
                raise ValueError("INSTRUMENT_TICK_SIZE_MISSING")
            now = datetime.now(timezone.utc)
            daily = fetch_history(symbol, "D", 35, budget_wait_seconds=1.5)
            intraday = fetch_strategy_history(symbol, "5", 20, now=now, budget_wait_seconds=5.5)
            result = replay_symbol(symbol, daily, intraday, tick_size=master["tick_sizes"][symbol], now=now)
            with _LOCK:
                _JOB["results"].append({k: v for k, v in result.items() if k != "potential_setups"})
                _JOB["potential_setups"].extend(result["potential_setups"])
        except (MarketDataUnavailable, ValueError, TypeError, KeyError) as exc:
            with _LOCK:
                _JOB["failures"].append({"symbol": symbol, "reason": str(exc)[:220]})
        except Exception as exc:
            with _LOCK:
                _JOB["failures"].append({"symbol": symbol, "reason": type(exc).__name__})
        with _LOCK:
            _JOB["symbols_done"] = index + 1
        # Respect FYERS' shared REST quota when cold cache requires history calls.
        if index < len(symbols) - 1:
            sleep(5.1)
    with _LOCK:
        _JOB["status"] = "COMPLETE" if not _JOB["failures"] else "PARTIAL"
        _JOB["completed_at"] = datetime.now(IST).isoformat()
        audit_payload = {
            "job_id": _JOB["job_id"], "status": _JOB["status"],
            "symbols_total": _JOB["symbols_total"], "symbols_done": _JOB["symbols_done"],
            "results": _JOB["results"], "potential_setups": _JOB["potential_setups"],
            "failures": _JOB["failures"], "entry_authorized": False,
            "live_orders_enabled": False, "classification": "RESEARCH_PATTERN_ONLY",
        }
    try:
        from core.journal import append_event
        append_event("MISSED_TRADE_AUDIT_COMPLETED", audit_payload)
        with _LOCK:
            _JOB["journal_persisted"] = True
    except Exception:
        with _LOCK:
            _JOB["journal_persisted"] = False


def start_audit():
    with _LOCK:
        if _JOB.get("status") in {"RUNNING", "QUEUED"}:
            return snapshot()
        job_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        _JOB.update({"status": "QUEUED", "job_id": job_id, "started_at": datetime.now(IST).isoformat(),
                     "completed_at": None, "symbols_total": len(WATCHLIST), "symbols_done": 0,
                     "results": [], "potential_setups": [], "failures": [],
                     "entry_authorized": False, "live_orders_enabled": False, "journal_persisted": False})
    thread = Thread(target=_run_job, args=(job_id, list(WATCHLIST.keys())),
                    name="missed-trade-audit", daemon=True)
    thread.start()
    return snapshot()
