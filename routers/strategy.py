"""FYERS-only configured-universe scanner and research signal API."""
from decimal import Decimal
from datetime import datetime,timezone,timedelta
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import time
import threading
import math
from zoneinfo import ZoneInfo
from fastapi import APIRouter,HTTPException,Query
from pydantic import BaseModel,Field
from services.fyers_history import fetch_history
from services.strategy_engine import evaluate_setup, confirmed_intraday_structure
from services.candle_store_scanner_bundle import strategy_candle_bundle
from services.market_data import MarketDataUnavailable,WATCHLIST,SECTOR_MAP,fetch_live_quotes_with_depth
from services.session_guard import session_policy,is_nse_trading_day
from services.market_context import (relative_strength_score, market_regime,
    liquidity_score_from_average_turnover, adr_score_from_average_range_pct)
from services.scanner import rank_candidates
from services.exchange_calendar import load_nse_holidays, previous_nse_session
from services.scanner import load_instrument_tick_sizes
from services.regime_guard import confirm_regime
from core.time_utils import candle_is_complete, epoch_datetime, epoch_ist_date, normalize_epoch_seconds
from core.database import connect
from recovery.kill_switch import entries_blocked
from services.scan_validation import (validate_candles, verify_indicators,
    validate_setup_decision)
from services.candidate_economics import round_trip_net_reward_risk, size_quantity_for_risk
from services.paper_risk_config import (RISK_PER_TRADE_PCT, MAX_OPEN_POSITIONS,
    MINIMUM_REWARD_RISK, CASH_UTILIZATION_CAP, MIS_MAX_LEVERAGE, get_starting_capital)

router=APIRouter()

@contextmanager
def _measure_symbol_stage(timings: dict, symbol: str, stage: str):
    started = time.monotonic()
    try:
        yield
    finally:
        stages = timings.setdefault(symbol, {})
        stages[stage] = round(max(0.0, time.monotonic() - started), 4)


SCANNER_SYMBOL_WORKERS = 6

def _prepare_intraday_candidate(symbol, m5, quote, now, observed_at, *,
                               expected_sessions=None, feed_generation=None):
    """Consume the shared Data Feed preparation snapshot, then add scanner quote context."""
    try:
        from services.scanner_data_preparation import prepare_intraday_feed
        prepared = prepare_intraday_feed(
            WATCHLIST[symbol], m5, observed_at,
            expected_sessions=expected_sessions,
            feed_generation=feed_generation,
        )
        if prepared.get("status") != "READY":
            return prepared
        m5 = list(prepared.get("five_minute_candles") or [])
        research_quote, quote_issue = _research_quote_context(quote, m5)
        if research_quote is None:
            return {"status": "QUOTE_UNAVAILABLE", "reason": quote_issue,
                    "feed_generation": prepared.get("feed_generation")}
        result = {
            "status": "READY",
            "m5": m5,
            "validation": prepared.get("five_minute_validation"),
            "current_session_validation": prepared.get("current_session_validation"),
            "research_quote": research_quote,
            "m15": prepared.get("fifteen_minute_candles") or [],
            "feed_generation": prepared.get("feed_generation"),
            "current_5m_volume_verified": prepared.get("current_5m_volume_verified") is True,
            "volume_unverified_timestamps": list(prepared.get("volume_unverified_timestamps") or []),
            "current_session_cumulative_volume_valid": prepared.get("current_session_cumulative_volume_valid") is True,
            "current_session_cumulative_volume_reason": prepared.get("current_session_cumulative_volume_reason"),
            "current_session_cumulative_volume": prepared.get("current_session_cumulative_volume"),
            "current_session_cumulative_volume_timestamp": prepared.get("current_session_cumulative_volume_timestamp"),
            "current_session_cumulative_volume_observation_timestamp": prepared.get("current_session_cumulative_volume_observation_timestamp"),
            "current_session_cumulative_volume_quote_age_seconds": prepared.get("current_session_cumulative_volume_quote_age_seconds"),
            "current_5m_volume_diagnostics": list(prepared.get("current_5m_volume_diagnostics") or []),
            "historical_volume_baseline": prepared.get("historical_volume_baseline") or {},
            "historical_volume_baseline_status": prepared.get("historical_volume_baseline_status"),
            "time_of_day_rvol": prepared.get("time_of_day_rvol"),
            "time_of_day_rvol_diagnostics": prepared.get("time_of_day_rvol_diagnostics") or {},
        }
        return result
    except Exception as exc:
        return {"status": "ERROR", "reason": type(exc).__name__ + ": " + str(exc)[:140]}



def _evaluate_ranked_candidate_decision(symbol, m5, m15, prepared, ctx, tick_size, regime, security_control=None):
    """Evaluate one immutable candidate once and independently validate its decision."""
    today = prepared["today"]
    intraday_obstacle_evidence = confirmed_intraday_structure(m5, m15)
    obstacles = (list(ctx["obstacles"]) + [prepared["day_high"], prepared["day_low"]]
                 + [Decimal(item["price"]) for item in intraday_obstacle_evidence])
    minimum_score = 82 if regime["regime"] in {"WEAK_BULLISH", "WEAK_BEARISH"} else 75
    rolling_snapshot = prepared.get("indicator_snapshot")
    setup_args = {"tick_size": tick_size, "obstacles": obstacles,
        "indicator_snapshot": rolling_snapshot,
        "feed_generation": prepared.get("feed_generation"),
        "require_indicator_snapshot": True,
        "adr_abs": str(ctx["adr_abs"]), "day_range": str(prepared["day_range"]),
        "relative_strength": str(ctx["relative_strength"]), "liquidity": str(ctx["liquidity"]),
        "minimum_score": minimum_score, "session_candles": today,
        "time_of_day_rvol": ctx["tod_rvol"], "day_open": today[0]["open"],
        "spread_pct": ctx["research_quote"]["spread_pct"],
        "obstacle_evidence": intraday_obstacle_evidence}
    try:
        # One strategy evaluation is sufficient. The independent Decimal
        # validator checks the resulting decision without replaying the engine.
        result = evaluate_setup(symbol, m5, m15, **setup_args)
        decision_validation = validate_setup_decision(result, m5,
            minimum_score=minimum_score, tick_size=tick_size, candles_15m=m15,
            reference_indicators=(prepared.get("indicator_validation") or {}).get("reference_values"))
        security_decision = None
        if result.get("status") == "SIGNAL":
            from services.security_controls import evaluate_security_control
            security_decision = evaluate_security_control(
                security_control, side=result.get("side"),
                ltp=(ctx.get("research_quote") or {}).get("price"),
            )
            result = dict(result)
            result["security_control"] = security_decision
            if not security_decision["allowed"]:
                result["status"] = "REJECTED"
                result["reason"] = "SECURITY_REGULATORY_CONTROL_BLOCKED:" + ",".join(security_decision["reasons"])
        return {"setup_args": setup_args, "result": result,
                "decision_validation": decision_validation,
                "security_control": security_decision}
    except Exception as exc:
        return {"error": type(exc).__name__ + ": " + str(exc)[:160]}

def _validate_ranked_candidate_inputs(symbol, m5, m15, local_date,
                                      current_session_validation, historical_volume_baseline):
    """Validate indicators while consuming feed-owned candle and session-baseline results."""
    today = [x for x in m5 if epoch_datetime(x["timestamp"]).astimezone(IST).date() == local_date]
    baseline = historical_volume_baseline or {}
    # Data Feed already validates all 20 expected reference sessions as part
    # of the same-time RVOL calculation. Reuse that result rather than running
    # a second 20-session candle/timestamp audit in Scanner.
    integrity = {
        "valid": baseline.get("status") == "VALID",
        "status": baseline.get("status") or "NOT_CHECKED",
        "valid_sessions": baseline.get("valid_sessions", 0),
        "expected_sessions": baseline.get("required_sessions", 20),
        "rejected_sessions": list(baseline.get("rejected_sessions") or []),
        "source": "DATA_FEED_SHARED_VOLUME_BASELINE",
    }
    today_validation = current_session_validation or {
        "status": "FAIL", "valid": False, "candles_checked": len(today),
        "error_count": 1, "errors": [{"reason": "SHARED_CURRENT_SESSION_VALIDATION_MISSING"}],
    }
    from services.rolling_indicators import get_indicator_snapshot
    # Scanner symbols are display names; rolling-indicator state is keyed by
    # canonical FYERS symbols from Candle Store.
    indicator_snapshot = get_indicator_snapshot(WATCHLIST.get(symbol, symbol))
    indicator_validation = (
        verify_indicators(m5, m15, indicator_snapshot=indicator_snapshot)
        if len(m15) >= 30 and today and today_validation["valid"] else None
    )
    day_range = (max(float(x["high"]) for x in today) - min(float(x["low"]) for x in today)) if today else None
    day_high = max(float(x["high"]) for x in today) if today else None
    day_low = min(float(x["low"]) for x in today) if today else None
    return {"today": today, "integrity": integrity, "today_validation": today_validation,
            "indicator_validation": indicator_validation, "indicator_snapshot": indicator_snapshot,
            "day_range": day_range,
            "day_high": day_high, "day_low": day_low}

def _safe_validate_ranked_candidate_inputs(symbol, m5, m15, local_date,
                                            current_session_validation, historical_volume_baseline):
    """Convert an unexpected per-symbol validation exception into an isolated result."""
    try:
        return _validate_ranked_candidate_inputs(
            symbol, m5, m15, local_date, current_session_validation, historical_volume_baseline)
    except Exception as exc:
        return {"error": type(exc).__name__ + ": " + str(exc)[:180]}


def _expected_trailing_sessions(previous_session, holidays, count=20):
    """Build the chronological exchange-session window once per scan."""
    sessions=[]
    cursor=previous_session
    while len(sessions)<count:
        sessions.append(cursor.isoformat())
        cursor=previous_nse_session(cursor,holidays)
    sessions.reverse()
    return sessions

class BacktestReplayRequest(BaseModel):
    candles_by_symbol:dict[str,list[dict]]={}
    signals:list[dict]=Field(max_length=10000)
    starting_equity:str="5000"
    risk_pct:str=".5"
    max_slots:int=Field(default=2,ge=1,le=2)
    max_daily_losses:int=Field(default=3,ge=1,le=3)

class WalkForwardRequest(BaseModel):
    trades:list[dict]=Field(max_length=10000)
    folds:int=Field(default=3,ge=2,le=5)
    holdout_fraction:str='.20'
    embargo_trades:int=Field(default=5,ge=0,le=100)

class PortfolioStressRequest(BaseModel):
    returns_by_symbol:dict[str,list[str]]
    weights:dict[str,str]

class OutcomeValidationRequest(BaseModel):
    r_multiples:list[str]=Field(max_length=10000)
    bootstrap_samples:int=Field(default=5000,ge=100,le=20000)

IST=ZoneInfo("Asia/Kolkata")

def _active_kill_levels():
    """Return every active emergency freeze; database uncertainty blocks scans."""
    try:
        with connect() as db:
            frozen=entries_blocked(db)
            rows=db.execute("SELECT level FROM kill_switch_state WHERE active=1 ORDER BY level").fetchall()
            levels=[row["level"] for row in rows]
            legacy=db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
            if legacy and str(legacy["value"]).strip().upper() not in {"OFF","0","FALSE",""}:
                levels.append("LEGACY_KILL_SWITCH")
            return sorted(set(levels)) if frozen else []
    except Exception:
        return ["DATABASE_UNAVAILABLE"]


def _completed(candles,minutes,now):
    """Keep only broker candles whose full interval has ended; reject malformed times."""
    result=[]
    for candle in candles:
        try:
            if candle_is_complete(candle["timestamp"],minutes*60,now=now):
                result.append(candle)
        except (KeyError,TypeError,ValueError,OverflowError):
            continue
    return result

def _bar_feed_fresh(candles,minutes,now,max_age_seconds):
    if not candles:return False
    try:
        end=epoch_datetime(candles[-1]["timestamp"])+timedelta(minutes=minutes)
        age=(now.astimezone(timezone.utc)-end).total_seconds()
        return 0<=age<=max_age_seconds
    except (KeyError,TypeError,ValueError,OverflowError):
        return False

def _research_market_regime(index5, index15, vix_value, vix_intraday_fresh,
                            breadth_up, breadth_down, breadth_observations,
                            index_context_ready, index_context_issue=None):
    """Classify regime only from fresh intraday context; otherwise retain research-only state."""
    unavailable=[]
    if breadth_observations > 0 and index_context_ready and vix_intraday_fresh:
        try:
            return market_regime(index5, index15, vix_value, breadth_up, breadth_down, breadth_observations)
        except Exception as exc:
            unavailable.append("MARKET_REGIME_CALCULATION_FAILED:" + type(exc).__name__)
    if not index_context_ready:
        unavailable.append(index_context_issue or "NIFTY_INTRADAY_CONTEXT_NOT_FRESH")
    if not vix_intraday_fresh:
        unavailable.append("FRESH_COMPLETED_VIX_5M_REQUIRED")
    if breadth_observations <= 0:
        unavailable.append("INSUFFICIENT_LIVE_BREADTH_COVERAGE")
    return {"regime":"ABNORMAL_MARKET","entries_allowed":False,
            "reason":"MARKET_CONTEXT_INCOMPLETE",
            "classification_reasons":unavailable,
            "block_reasons":list(unavailable)}


def _daily_context(daily, current_session_date=None):
    """Build completed-session ADR and confirmed forward structure without look-ahead."""
    if current_session_date is not None:
        daily=[row for row in daily if epoch_ist_date(row["timestamp"]) < current_session_date]
    if len(daily)<20:raise ValueError("At least 20 completed daily FYERS candles required.")
    recent=daily[-14:]
    adr_abs=sum(float(x["high"])-float(x["low"]) for x in recent)/len(recent)
    adr_pct=sum((float(x["high"])-float(x["low"]))/float(x["close"])*100 for x in recent)/len(recent)
    previous=daily[-1]
    obstacles=[float(previous["high"]),float(previous["low"])]
    start=max(2,len(daily)-42)
    for index in range(start,len(daily)-2):
        high=float(daily[index]["high"]);low=float(daily[index]["low"])
        left=daily[index-2:index];right=daily[index+1:index+3]
        if all(high>float(x["high"]) for x in left) and all(high>=float(x["high"]) for x in right):
            obstacles.append(high)
        if all(low<float(x["low"]) for x in left) and all(low<=float(x["low"]) for x in right):
            obstacles.append(low)
    if current_session_date is not None:
        current_week=current_session_date.isocalendar()[:2];weekly={}
        for row in daily:
            week=epoch_ist_date(row["timestamp"]).isocalendar()[:2]
            if week<current_week:
                bucket=weekly.setdefault(week,{"high":float(row["high"]),"low":float(row["low"])})
                bucket["high"]=max(bucket["high"],float(row["high"]))
                bucket["low"]=min(bucket["low"],float(row["low"]))
        if weekly:
            completed=weekly[max(weekly)]
            obstacles.extend([completed["high"],completed["low"]])
    return adr_abs,adr_pct,list(dict.fromkeys(obstacles))

def _research_quote_context(quote,candles):
    """Use receive-fresh LTP for research; keep trade-grade quote readiness separate."""
    try:
        breadth_ready=bool(
            isinstance(quote,dict)
            and quote.get("breadth_valid")
            and quote.get("breadth_fresh")
        )
        execution_ready=bool(
            breadth_ready
            and quote.get("quote_valid")
            and quote.get("quote_fresh")
            and quote.get("entry_eligible")
        )
        if breadth_ready:
            price=float(quote.get("ltp") or 0)
            opening=float(quote.get("open") or 0)
        else:
            current_day=epoch_ist_date(candles[-1]["timestamp"]) if candles else None
            today=[row for row in (candles or []) if epoch_ist_date(row["timestamp"])==current_day]
            if not today:
                return None,"NO_CURRENT_SESSION_COMPLETED_CANDLE_FOR_RESEARCH"
            price=float(today[-1]["close"])
            opening=float(today[0]["open"])
        if not math.isfinite(price) or not math.isfinite(opening) or price<=0 or opening<=0:
            return None,"POSITIVE_FINITE_RESEARCH_PRICE_OR_SESSION_OPEN_REQUIRED"
        raw_spread=quote.get("spread_pct") if breadth_ready else None
        spread=float(raw_spread) if raw_spread is not None else None
        if spread is not None and (not math.isfinite(spread) or spread<0):
            return None,"INVALID_OBSERVED_SPREAD_PERCENT"
        return ({"price":price,"open":opening,"spread_pct":spread,
                 "execution_quote_ready":bool(execution_ready and spread is not None),
                 "spread_basis":"OBSERVED" if spread is not None else "UNAVAILABLE"}, None)
    except (TypeError,ValueError,OverflowError):
        return None,"INVALID_RESEARCH_PRICE_OPEN_OR_SPREAD"


def _market_signal_gate(regime):
    """Return the hard new-signal decision for the approved market regime policy."""
    regime = regime if isinstance(regime, dict) else {}
    name = str(regime.get("regime") or "ABNORMAL_MARKET").upper()
    allowed = {"STRONG_BULLISH", "WEAK_BULLISH", "STRONG_BEARISH", "WEAK_BEARISH"}
    if name in allowed and regime.get("entries_allowed") is True:
        return {"allowed": True, "regime": name,
                "minimum_score": 82 if name in {"WEAK_BULLISH", "WEAK_BEARISH"} else 75}
    reasons = list(regime.get("block_reasons") or regime.get("classification_reasons") or [])
    if name not in allowed:
        reasons.insert(0, "MARKET_REGIME_NOT_ALLOWED:" + name)
    elif not reasons:
        reasons = ["MARKET_ENTRIES_NOT_ALLOWED"]
    return {"allowed": False, "reason": "MARKET_REGIME_BLOCKED",
            "regime": name, "block_reasons": list(dict.fromkeys(reasons))}


def _research_liquidity_score(average_turnover, spread_pct):
    """Use the canonical ranking component; this never rejects a candidate."""
    return liquidity_score_from_average_turnover(average_turnover, spread_pct)

def _daily_candidate_prefilter(symbol,daily,index_daily,vix_value=None,current_session_date=None):
    """Prepare daily context without arbitrary turnover, ADR or sector rejection."""
    turnovers=[Decimal(str(row["close"]))*Decimal(str(row["volume"])) for row in daily[-20:]]
    average_turnover=sum(turnovers,Decimal(0))/Decimal(len(turnovers))
    adr_abs,adr_pct,obstacles=_daily_context(daily,current_session_date=current_session_date)
    rs20=relative_strength_score(daily,index_daily,lookback=20)
    rs5=relative_strength_score(daily,index_daily,lookback=5)
    relative_strength_available = rs20 is not None and rs5 is not None
    # Missing shared NIFTY daily history is neutral for ranking, not a candidate gate.
    relative_strength = (rs20+rs5)/2 if relative_strength_available else Decimal("50")
    return {
        "adr_abs":adr_abs,"adr_pct":adr_pct,"obstacles":obstacles,
        "relative_strength":relative_strength,
        "relative_strength_available":relative_strength_available,
        "relative_strength_reason":None if relative_strength_available else "DUAL_RELATIVE_STRENGTH_HISTORY_UNAVAILABLE",
        "sector":SECTOR_MAP.get(symbol,"UNCLASSIFIED"),
        "sector_classified":symbol in SECTOR_MAP,
        "average_turnover":average_turnover,
        "adr_score":adr_score_from_average_range_pct(adr_pct),
    },None


def _scanner_stage_diagnostic(*, reached, passed=None, reason=None, **details):
    """Serialize a stage result without treating an unvisited stage as a failure."""
    status = "NOT_REACHED" if not reached else ("PASSED" if passed else "FAILED")
    result = {"status": status, **details}
    result["reason"] = (
        None if status == "PASSED"
        else "NOT_REACHED" if status == "NOT_REACHED"
        else reason if reason else "STAGE_FAILED_WITHOUT_REASON"
    )
    return result


def _setup_stage_failure_reasons(diagnostics, stage):
    """Collect actual rejection reasons recorded for one strategy sub-stage."""
    reasons = []
    for window in (diagnostics or {}).get("window_records") or []:
        if window.get("rejection_stage") == stage and window.get("rejection_reason"):
            reasons.append(str(window["rejection_reason"]))
        for attempt in window.get("attempts") or []:
            if attempt.get("rejection_stage") == stage and attempt.get("rejection_reason"):
                reasons.append(str(attempt["rejection_reason"]))
    return list(dict.fromkeys(reasons))


def _scan_validation_status(symbol_failures, eligible_outcomes_complete):
    """Per-symbol failures are skips/rejections, not failures of other symbols.

    The scan is degraded only when an eligible ranked candidate has no final
    outcome. Availability of every configured watchlist symbol is not required.
    """
    return "PASS" if eligible_outcomes_complete else "DEGRADED"


def _record_candidate_evaluation_error(symbol, exc, validation_counts,
                                        validation_failures, symbol_skip_reasons):
    """Account for candidate evaluation exceptions as independent validation failures."""
    validation_counts["candidate_evaluation_failed"] += 1
    detail = {"reason": type(exc).__name__, "message": str(exc)[:180]}
    validation_failures.append({
        "symbol": symbol,
        "stage": "CANDIDATE_EVALUATION",
        "details": [detail],
    })
    symbol_skip_reasons[symbol] = (
        "INTRADAY_OR_CANDIDATE_EVALUATION_FAILED: "
        + type(exc).__name__ + ": " + str(exc)[:140]
    )

def _apply_breadth_coverage_blocker(regime, breadth_observations, requested_count):
    """Keep all machine-readable regime blocker fields synchronized."""
    reasons = list(regime.get("classification_reasons") or [])
    reason = (
        f"INSUFFICIENT_LIVE_BREADTH_COVERAGE:"
        f"{breadth_observations}/{requested_count}_REQUIRED_20"
    )
    if reason not in reasons:
        reasons.append(reason)
    regime.update({
        "observed_regime": regime.get("regime"),
        "regime": "ABNORMAL_MARKET",
        "entries_allowed": False,
        "classification_reasons": reasons,
        "block_reasons": list(reasons),
    })
    return regime

def _scanner_history_preload_snapshot():
    """Return startup history-preload diagnostics without dispatching provider requests."""
    from services.scanner_history_preload import snapshot
    return snapshot()


def _validated_scan_symbols(symbols: str) -> list[str]:
    """Validate against the actual configured universe, including its full default set."""
    requested=list(dict.fromkeys(x.strip().upper() for x in symbols.split(",") if x.strip()))
    if not requested or len(requested)>len(WATCHLIST):
        raise HTTPException(400,f"Provide 1–{len(WATCHLIST)} comma-separated NSE symbols.")
    unknown=[x for x in requested if x not in WATCHLIST]
    if unknown:
        raise HTTPException(400,{"message":"Symbols must belong to the configured NSE watchlist.","unknown":unknown})
    return requested


@router.get("/scan/research/status")
def automatic_research_status():
    """Read scheduler and current-session evidence without FYERS requests."""
    from services.research_scanner_worker import snapshot
    from monitoring.paper_session_evidence import get_paper_session_evidence
    current = snapshot()
    from services.scanner_history_preload import snapshot as history_preload_snapshot
    current["history_preload"] = history_preload_snapshot()
    current["paper_session_evidence"] = get_paper_session_evidence(datetime.now(IST).date().isoformat())
    current["entry_authorized"] = False
    current["live_orders_enabled"] = False
    return current


def _guarded_research_scan(symbols: str):
    """Apply the same readiness and single-scan gate to every HTTP scan entry point."""
    from services.research_scanner_worker import (
        _check_market_data_readiness, acquire_scan_slot, release_scan_slot,
        begin_scan_progress,
    )
    readiness = _check_market_data_readiness()
    if readiness.get("status") != "READY":
        return {
            "status": "WAITING_FOR_MARKET_DATA",
            "reason": readiness.get("reason", "Required market data is not ready."),
            "data_readiness": readiness,
            "signals": [],
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    if not acquire_scan_slot():
        return {
            "status": "SCAN_ALREADY_RUNNING",
            "reason": "Another manual or automatic scan is already running; this request was not queued.",
            "signals": [],
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    begin_scan_progress("STARTING", "Readiness checks passed; initializing guarded research scan.")
    try:
        return scan(symbols)
    finally:
        release_scan_slot()


@router.get("/scan")
def scan_endpoint(symbols:str=Query(default=",".join(WATCHLIST.keys()),max_length=1200)):
    return _guarded_research_scan(symbols)


def scan(symbols:str=Query(default=",".join(WATCHLIST.keys()),max_length=1200)):
    def progress(stage, detail):
        try:
            from services.research_scanner_worker import update_scan_progress
            update_scan_progress(stage, detail)
        except Exception:
            pass
    requested=_validated_scan_symbols(symbols)
    scan_started_monotonic=time.monotonic()
    performance={}
    symbol_scan_timings={}
    # The scanner is research-only: an active entry kill switch must not
    # suppress market observation. The paper broker rechecks it atomically
    # immediately before creating a simulated position.
    now=datetime.now(timezone.utc);local=now.astimezone(IST);policy=session_policy(now)
    # No full socket diagnostic snapshot is taken here. The canonical candle
    # bundle supplies its own generation and synchronization status.
    feed_generation=None
    calendar=load_nse_holidays()
    calendar_available=bool(calendar.get("available"))
    holidays=calendar.get("holidays") or []
    # If the holiday feed is temporarily unavailable, allow weekday research
    # using the weekday calendar approximation. Final paper fills still fail
    # closed unless the authoritative NSE calendar is verified.
    if not is_nse_trading_day(local.date(),holidays):
        return {"status":"OBSERVE_ONLY","reason":"NOT_A_TRADING_DAY",
            "calendar_available":calendar_available,"source":"FYERS","signals":[]}
    requested_universe=list(requested)
    master=load_instrument_tick_sizes(allow_network=False)
    tick_sizes=master.get("tick_sizes") or {}
    security_controls=master.get("security_controls") or {}
    missing_ticks=[s for s in requested_universe if s not in tick_sizes]
    # Missing instrument metadata is a per-symbol skip, not a scan-wide
    # readiness failure. Symbols with known tick sizes continue independently.
    requested=[s for s in requested_universe if s in tick_sizes]
    if not requested:
        skipped=[{"symbol":symbol,"status":"SKIPPED",
                  "reason":"SYMBOL_MISSING_FROM_ACTIVE_FYERS_INSTRUMENT_MASTER",
                  "source":"FYERS_INSTRUMENT_MASTER","entry_authorized":False}
                 for symbol in requested_universe]
        return {"status":"RESEARCH_ONLY","source":"FYERS_STARTUP_HISTORY_CACHE_AND_WEBSOCKET_QUOTES",
            "reason":("INSTRUMENT_MASTER_PRELOAD_FAILED: "+str(master.get("detail") or master.get("reason")) if not master.get("valid") else "NO_SYMBOLS_HAVE_VALID_ACTIVE_INSTRUMENT_METADATA"),
            "instrument_master_diagnostic":master,
            "universe_requested":len(requested_universe),"universe_ranked":0,
            "scan_validation":{"status":"PASS","counts":{},"failure_count":0,
                "checks_performed":0,"method":"PER_ELIGIBLE_SYMBOL_VALIDATION"},
            "scan_coverage":{"requested":len(requested_universe),"eligible_symbols":0,
                "instrument_master_missing_symbols":missing_ticks,
                "instrument_master_available":bool(master.get("valid")),
                "requested_symbols":requested_universe,"symbol_skip_reasons":{
                    symbol:"SYMBOL_MISSING_FROM_ACTIVE_FYERS_INSTRUMENT_MASTER"
                    for symbol in requested_universe}},
            "signals":skipped,"entry_authorized":False,"live_orders_enabled":False}
    # Research runs throughout regular NSE hours; entry policy is enforced separately.
    session_live = (local.hour, local.minute) >= (9, 15) and (local.hour, local.minute) < (15, 30)
    if not session_live:
        return {"status":"OBSERVE_ONLY","reason":policy["activity"],"source":"FYERS","signals":[]}
    expected_previous_session=previous_nse_session(local.date(),holidays)
    # NIFTY intraday context is diagnostic only. Its absence must not prevent
    # clean individual equity symbols from being researched or paper-traded.
    market_context_started=time.monotonic()
    index5=[];index15=[];index_context_ready=False;index_context_issue=None
    vix5=[];vix_intraday_fresh=False;vix_context_issue=None
    try:
        progress("INDEX_CONTEXT", "Reading NIFTY 5m/15m candles from the canonical read-only Candle Store.")
        index_bundle=strategy_candle_bundle("NSE:NIFTY50-INDEX",None,now=now)
        index5=_completed(index_bundle.get("candles_5m"),5,now)
        if not index_bundle.get("synchronized"):
            index_context_issue="NIFTY_CANONICAL_FEED_SYNC_FAILED:"+str(index_bundle.get("reason") or "UNKNOWN")
            index15=[]
        else:
            index15=_completed(index_bundle["candles_15m"],15,now)
        index_context_ready=bool(_bar_feed_fresh(index5,5,now,360)
                                 and _bar_feed_fresh(index15,15,now,960)
                                 and index_bundle.get("synchronized"))
        if not index_context_ready:
            index_context_issue="NIFTY_COMPLETED_5M_15M_CONTEXT_NOT_FRESH"
    except Exception as exc:
        index_context_issue="NIFTY_INTRADAY_CONTEXT_UNAVAILABLE: "+type(exc).__name__+": "+str(exc)[:140]
    try:
        progress("VIX_CONTEXT", "Reading India VIX 5m candles from the canonical read-only Candle Store.")
        vix_bundle=strategy_candle_bundle("NSE:INDIAVIX-INDEX",None,now=now,
                                         include_volume_diagnostics=False)
        vix5=_completed(vix_bundle.get("candles_5m"),5,now)
        vix_intraday_fresh=bool(vix_bundle.get("synchronized")
                                and _bar_feed_fresh(vix5,5,now,360))
    except Exception as exc:
        vix5=[]
        vix_context_issue="VIX_INTRADAY_CACHE_OR_SOCKET_UNAVAILABLE: "+type(exc).__name__+": "+str(exc)[:180]
    # A daily VIX close can support conservative research filters, but never
    # substitutes for fresh intraday context when authorizing an entry.
    vix_daily=[];vix_daily_issue=None
    if not vix_intraday_fresh:
        try:
            vix_daily_raw=fetch_history("NSE:INDIAVIX-INDEX","D",35,require_cached=True)
            vix_daily=[x for x in vix_daily_raw if epoch_datetime(x["timestamp"]).astimezone(IST).date()<local.date()]
        except Exception as exc:
            vix_daily_issue="VIX_DAILY_CACHE_UNAVAILABLE: "+type(exc).__name__+": "+str(exc)[:180]
            # Shared VIX unavailability restricts regime/entry authorization,
            # but must not prevent research of otherwise clean equities.
            vix_daily=[]
    vix_daily_fresh = bool(
        vix_daily and epoch_ist_date(vix_daily[-1]["timestamp"]) == expected_previous_session
    )
    # Use a conservative research-only assumption if both VIX sources fail.
    # Fresh intraday VIX is still required by _research_market_regime for entries.
    vix_value=float(
        vix5[-1]["close"] if vix_intraday_fresh
        else vix_daily[-1]["close"] if vix_daily_fresh
        else 20.0
    )
    # Quotes API tt is not last-trade time. Breadth uses fresh received LTP;
    # each paper entry independently requires its own fresh two-sided quote.
    progress("LIVE_BREADTH", "Collecting fresh LTP breadth observations from Quote Snapshot Store; per-symbol two-sided quote checks run only for actual paper candidates.")
    try:
        quotes=fetch_live_quotes_with_depth(requested, include_depth=False, allow_rest_fallback=False)
        quote_map={q["symbol"]:q for q in quotes if isinstance(q,dict) and q.get("symbol")}
    except Exception as exc:
        # Quote failure removes breadth/executable-quote evidence, but does
        # not stop research from clean completed candle history.
        quote_map={}
        performance["quote_collection_error"]=type(exc).__name__
    progress("INDEX_DAILY", "Reading previous-session NIFTY daily context from the startup cache.")
    index_daily_issue=None
    try:
        index_daily_raw=fetch_history("NSE:NIFTY50-INDEX","D",35,require_cached=True)
        index_daily=[x for x in index_daily_raw if epoch_datetime(x["timestamp"]).astimezone(IST).date()<local.date()]
    except Exception as exc:
        index_daily=[]
        index_daily_issue="NIFTY_DAILY_CACHE_UNAVAILABLE: "+type(exc).__name__+": "+str(exc)[:180]
    if not index_daily or epoch_ist_date(index_daily[-1]["timestamp"])!=expected_previous_session:
        # Relative-strength-dependent candidates will be skipped individually;
        # the rest of the requested universe still proceeds through research.
        index_daily=[]
        index_daily_issue=index_daily_issue or "NIFTY_DAILY_HISTORY_STALE_OR_MISSING_PREVIOUS_SESSION"
    performance["market_context_cache_errors"]={key:value for key,value in {
        "nifty_intraday":index_context_issue,"vix_intraday":vix_context_issue,
        "vix_daily":vix_daily_issue,"nifty_daily":index_daily_issue}.items() if value}
    performance["market_context_seconds"]=round(time.monotonic()-market_context_started,3)
    daily_history_started=time.monotonic()
    daily_by_symbol={};breadth_up=breadth_down=breadth_observations=0;symbol_skip_reasons={}
    breadth_missing_symbols=[]
    daily_history_failures=[]
    validation_counts={"daily_checked":0,"daily_failed":0,"intraday_checked":0,"intraday_failed":0,"intraday_stale":0,"indicator_checked":0,"indicator_failed":0,"decision_checked":0,"decision_failed":0,"decision_validation_checked":0,"rvol_unavailable":0,"research_quote_unavailable":0,"daily_prefilter_data_failed":0,"candidate_evaluation_failed":0,"feed_sync_failed":0,"volume_unverified":0,"volume_baseline_failed":0,"watchlist_volume_checked":0,"watchlist_volume_verified":0,"watchlist_volume_check_failed":0,"watchlist_rvol_checked":0,"watchlist_rvol_failed":0}
    validation_failures=[]
    indicator_quality={}
    # Read independent daily series concurrently from the startup SQLite cache.
    # This stage is cache-only and never dispatches a provider request.
    def _daily_history_result(symbol):
        with _measure_symbol_stage(symbol_scan_timings, symbol, "daily_history_fetch"):
            try:
                # The cache/database is the source of truth for this symbol.
                # Preload worker status is diagnostic only: WAITING for one
                # symbol must not reject it before checking whether valid cached
                # daily candles are already available. require_cached=True keeps
                # this scanner path strictly REST-free.
                return fetch_history(symbol,"D",35,require_cached=True),None
            except Exception as exc:
                return None,exc
    with ThreadPoolExecutor(max_workers=min(4,len(requested)),thread_name_prefix="tp-daily-history") as pool:
        daily_history_results=list(pool.map(_daily_history_result,requested))
    for symbol_index, (symbol, history_result) in enumerate(zip(requested,daily_history_results), start=1):
        progress("DAILY_HISTORY", f"Reading preloaded daily history {symbol_index}/{len(requested)} · {symbol}; missing cache entries are reported per symbol.")
        try:
            daily_raw,history_error=history_result
            if history_error is not None:
                raise MarketDataUnavailable("Daily history unavailable: "+str(history_error)[:160]) from history_error
            daily=[x for x in daily_raw if epoch_datetime(x["timestamp"]).astimezone(IST).date()<local.date()]
            if len(daily)<21:
                symbol_skip_reasons[symbol]="INSUFFICIENT_COMPLETED_DAILY_CANDLES"
                daily_history_failures.append(f"{symbol}: only {len(daily)} completed daily candles; 21 required")
                continue
            daily_validation=validate_candles(daily)
            validation_counts["daily_checked"]+=1
            if not daily_validation["valid"]:
                validation_counts["daily_failed"]+=1
                validation_failures.append({"symbol":symbol,"stage":"DAILY_CANDLES","details":daily_validation["errors"]})
                symbol_skip_reasons[symbol]="DAILY_CANDLE_INTEGRITY_FAILED"
                daily_history_failures.append(f"{symbol}: daily candle integrity failed")
                continue
            latest_daily_date=epoch_ist_date(daily[-1]["timestamp"])
            if latest_daily_date!=expected_previous_session:
                symbol_skip_reasons[symbol]="STALE_OR_MISSING_PREVIOUS_SESSION_DAILY_CANDLE"
                daily_history_failures.append(f"{symbol}: latest daily candle {latest_daily_date}; expected {expected_previous_session}")
                continue
            daily_by_symbol[symbol]=daily
            quote=quote_map.get(symbol)
            previous_close=float(daily[-1]["close"])
            live_price=float(quote.get("ltp") or 0) if quote and quote.get("breadth_valid") and quote.get("breadth_fresh") else 0
            # Breadth requires a recently received WebSocket LTP snapshot.
            # The exchange last-trade timestamp can legitimately be older
            # when a symbol has not traded recently; keep that separate from
            # receive freshness and from executable quote/depth validation.
            # Automatic paper entry validates a fresh two-sided L1 quote; explicit non-automatic authorization has the separate L2 depth gate.
            breadth_ok = bool(quote and quote.get("breadth_valid") and quote.get("breadth_fresh"))
            if previous_close>0 and live_price>0 and breadth_ok:
                breadth_observations+=1
                if live_price>previous_close:breadth_up+=1
                elif live_price<previous_close:breadth_down+=1
            else:
                breadth_missing_symbols.append(symbol)
                daily_history_failures.append(f"{symbol}: no fresh positive WebSocket LTP breadth observation")
        except Exception as exc:
            symbol_skip_reasons[symbol]=type(exc).__name__+": "+str(exc)[:140]
            daily_history_failures.append(f"{symbol}: {type(exc).__name__}: {str(exc)[:180]}")
            continue
    performance["daily_history_and_validation_seconds"]=round(time.monotonic()-daily_history_started,3)
    progress("MARKET_REGIME", f"Daily history loaded for {len(daily_by_symbol)}/{len(requested)} symbols; fresh breadth observations {breadth_observations}/{len(requested)}.")
    # Breadth is an execution-context quality check, never a scan-universe gate.
    # Any clean symbol can still be researched when fewer than 20 constituents
    # currently have fresh breadth observations.
    breadth_execution_limited = breadth_observations < 20
    progress("CANDIDATE_RANKING", "Calculating market regime and ranking eligible stock setups.")
    regime=_research_market_regime(index5,index15,vix_value,vix_intraday_fresh,
        breadth_up,breadth_down,breadth_observations,index_context_ready,index_context_issue)
    current_session_15m=[x for x in index15 if epoch_ist_date(x["timestamp"])==local.date()]
    regime.setdefault("classification_reasons", [])
    regime["block_reasons"] = list(regime.get("classification_reasons") or [])
    if breadth_execution_limited:
        _apply_breadth_coverage_blocker(regime, breadth_observations, len(requested))
    # Only a newly completed candle advances hysteresis. Replaying historical
    # bars with current breadth/VIX would introduce look-ahead into confirmation.
    if current_session_15m and not breadth_execution_limited:
        latest_bar_start=normalize_epoch_seconds(current_session_15m[-1]["timestamp"])
        regime_candidate=regime.get("regime","ABNORMAL_MARKET") if regime.get("entries_allowed") else "SIDEWAYS"
        try:
            confirmation=confirm_regime(regime_candidate,local.date().isoformat(),latest_bar_start)
        except Exception as exc:
            confirmation={"confirmed":False,"confirmations":0,
                "reason":"REGIME_CONFIRMATION_FAILED:"+type(exc).__name__}
        regime["hysteresis_history"]=[{"bar_timestamp":latest_bar_start,
            "regime":regime.get("regime"),"confirmed":confirmation["confirmed"],
            "confirmations":confirmation["confirmations"]}]
    else:
        confirmation={"confirmed":False,"confirmations":0,
            "reason":"BREADTH_OR_CURRENT_SESSION_INDEX_CONTEXT_INCOMPLETE"}
        regime["hysteresis_history"]=[]
    regime["hysteresis"]=confirmation
    # A directional classification is not sufficient on its first completed
    # 15m observation. The persisted two-distinct-bar confirmation is an actual
    # entry prerequisite, not dashboard-only diagnostics.
    if confirmation.get("confirmed") is not True:
        hysteresis_reasons=list(regime.get("block_reasons") or [])
        hysteresis_reason="REGIME_HYSTERESIS_NOT_CONFIRMED"
        if hysteresis_reason not in hysteresis_reasons:
            hysteresis_reasons.append(hysteresis_reason)
        regime["entries_allowed"]=False
        regime["block_reasons"]=hysteresis_reasons
    # The approved market policy is a hard signal gate. Only the four directional
    # regimes with confirmed two-bar hysteresis may produce a signal; SIDEWAYS,
    # HIGH_VOLATILITY, ABNORMAL_MARKET, incomplete context and any entries_allowed=False
    # state block all new signals.
    regime["signal_gate"]=_market_signal_gate(regime)
    market_gate_allowed=regime["signal_gate"]["allowed"]
    market_regime_name=regime["signal_gate"]["regime"]
    execution_blockers=[]
    # Reuse immutable scan-wide context instead of rebuilding it for every ranked symbol.
    expected_sessions=_expected_trailing_sessions(expected_previous_session,calendar["holidays"])
    index_completed=[x for x in index_daily if epoch_datetime(x["timestamp"]).astimezone(IST).date()<local.date()]
    index_daily_context_ready = (
        len(index_completed) >= 21
        and epoch_ist_date(index_completed[-1]["timestamp"]) == expected_previous_session
    )
    # Cheap daily-only gates run before per-symbol 5m cache reads. This preserves
    # every strategy gate while avoiding unnecessary local processing.
    daily_prefilter_started=time.monotonic()
    daily_precheck={}
    daily_items=[]
    for symbol,daily in daily_by_symbol.items():
        try:
            with _measure_symbol_stage(symbol_scan_timings,symbol,"daily_prefilter"):
                precheck,reason=_daily_candidate_prefilter(symbol,daily,index_completed,vix_value,current_session_date=local.date())
        except Exception as exc:
            precheck,reason=None,type(exc).__name__ + ": " + str(exc)[:140]
        if precheck:
            daily_precheck[symbol]=precheck
        if reason:
            symbol_skip_reasons[symbol]=reason
            continue
        daily_items.append((symbol,daily))
    performance["daily_prefilter_seconds"]=round(time.monotonic()-daily_prefilter_started,3)
    performance["daily_prefiltered_symbols"]=len(daily_by_symbol)-len(daily_items)
    performance["intraday_eligible_symbols"]=len(daily_items)
    candidates=[];inputs={};candidate_observations={}
    # The shared preparation worker performs the single Candle Store read used
    # for integrity, 15m synchronization, quote context and strategy evaluation.
    candidate_evaluation_started=time.monotonic()
    candidate_prep_items=[
        (symbol, [], quote_map.get(symbol), datetime.now(timezone.utc))
        for symbol,_daily in daily_items
    ]
    def _timed_candidate_preparation(item):
        started = time.monotonic()
        try:
            prepared = _prepare_intraday_candidate(
                item[0], item[1], item[2], now, item[3],
                expected_sessions=expected_sessions,
                feed_generation=feed_generation)
        except Exception as exc:
            prepared = {"status": "ERROR",
                        "reason": type(exc).__name__ + ": " + str(exc)[:140]}
        return item[0], prepared, round(max(0.0, time.monotonic() - started), 4)

    with ThreadPoolExecutor(max_workers=min(SCANNER_SYMBOL_WORKERS, len(candidate_prep_items)) or 1,
                            thread_name_prefix="tp-candidate-prepare") as pool:
        candidate_preparations = {
            symbol: (prepared, elapsed)
            for symbol, prepared, elapsed in pool.map(_timed_candidate_preparation, candidate_prep_items)
        }
    for symbol_index,(symbol,daily) in enumerate(daily_items,start=1):
        with _measure_symbol_stage(symbol_scan_timings, symbol, "candidate_evaluation"):
            progress("CANDIDATE_RANKING",f"Evaluating completed 5m setup data {symbol_index}/{len(daily_items)} · {symbol}.")
            try:
                quote=quote_map.get(symbol)
                m5=[]
                validation_counts["intraday_checked"]+=1
                prepared, preparation_seconds = candidate_preparations.get(
                    symbol, ({"status":"ERROR","reason":"CANDIDATE_PREPARATION_MISSING"}, None))
                if prepared.get("status") == "READY":
                    m5 = list(prepared.get("m5") or [])
                if preparation_seconds is not None:
                    symbol_scan_timings.setdefault(symbol, {})["candidate_preparation"] = preparation_seconds
                if prepared["status"]=="FEED_SYNC_FAILED":
                    validation_counts["feed_sync_failed"]+=1
                    validation_failures.append({"symbol":symbol,"stage":"CANONICAL_FEED_SYNC",
                        "details":[{"reason":prepared.get("reason"),
                                    "feed_generation":prepared.get("feed_generation")}]})
                    symbol_skip_reasons[symbol]="CANONICAL_FEED_SYNC_FAILED:"+str(prepared.get("reason") or "UNKNOWN")
                    continue
                if prepared["status"]=="CANDLE_INVALID":
                    validation_counts["intraday_failed"]+=1
                    validation_failures.append({"symbol":symbol,"stage":"FIVE_MINUTE_CANDLES","details":prepared["validation"]["errors"]})
                    symbol_skip_reasons[symbol]="FIVE_MINUTE_CANDLE_INTEGRITY_FAILED"
                    continue
                if prepared["status"]=="STALE":
                    validation_counts["intraday_stale"]+=1
                    validation_failures.append({"symbol":symbol,"stage":"FIVE_MINUTE_FRESHNESS",
                        "details":[{"reason":"COMPLETED_5M_FEED_STALE","latest_completed_timestamp":prepared.get("latest_timestamp"),
                            "latest_completed_age_seconds":prepared.get("latest_age_seconds"),
                            "checked_at":prepared.get("checked_at"),"maximum_age_seconds":360}]})
                    symbol_skip_reasons[symbol]="COMPLETED_5M_FEED_STALE"
                    continue
                if prepared["status"]=="FIFTEEN_MINUTE_STALE":
                    validation_counts["intraday_stale"]+=1
                    validation_failures.append({"symbol":symbol,"stage":"FIFTEEN_MINUTE_FRESHNESS",
                        "details":[{"reason":"COMPLETED_15M_FEED_STALE",
                            "latest_completed_timestamp":prepared.get("latest_15m_timestamp"),
                            "latest_completed_age_seconds":prepared.get("latest_15m_age_seconds"),
                            "maximum_age_seconds":prepared.get("maximum_age_seconds")}]})
                    symbol_skip_reasons[symbol]="COMPLETED_15M_FEED_STALE"
                    continue
                if prepared["status"]=="QUOTE_UNAVAILABLE":
                    quote_issue=prepared["reason"]
                    symbol_skip_reasons[symbol]=quote_issue
                    if quote_issue in {"NO_CURRENT_SESSION_COMPLETED_CANDLE_FOR_RESEARCH",
                                       "POSITIVE_RESEARCH_PRICE_OR_SESSION_OPEN_UNAVAILABLE",
                                       "INVALID_RESEARCH_PRICE_OPEN_OR_SPREAD"}:
                        validation_counts["research_quote_unavailable"]+=1
                        validation_failures.append({"symbol":symbol,"stage":"RESEARCH_QUOTE","details":[{"reason":quote_issue}]})
                    continue
                if prepared["status"]!="READY":
                    preparation_reason = (
                        "CANDIDATE_PREPARATION_FAILED:"
                        + str(prepared.get("reason") or prepared["status"])
                    )
                    symbol_skip_reasons[symbol] = preparation_reason
                    validation_failures.append({"symbol":symbol,"stage":"CANDIDATE_PREPARATION",
                        "details":[{"reason":prepared.get("reason") or prepared["status"],
                                    "status":prepared["status"]}]})
                    continue
                research_quote=prepared["research_quote"]
                m15=prepared["m15"]
                precheck=daily_precheck[symbol]
                adr_abs,adr_pct,obstacles=precheck["adr_abs"],precheck["adr_pct"],list(precheck["obstacles"])
                price=research_quote["price"];prev=float(daily[-1]["close"]);opening=research_quote["open"]
                if prev<=0:
                    symbol_skip_reasons[symbol]="INVALID_PREVIOUS_CLOSE"
                    continue
                gap=abs(opening-prev)/prev*100
                spread=research_quote["spread_pct"]
                candidate_observations[symbol]={
                  "five_minute_candles":len(m5),"fifteen_minute_candles":len(m15),
                  "latest_five_minute_timestamp":m5[-1].get("timestamp") if m5 else None,
                  "latest_fifteen_minute_timestamp":m15[-1].get("timestamp") if m15 else None,
                  "research_price":price,"price_valid":math.isfinite(price) and price>0,
                  "spread_pct":spread,"spread_basis":research_quote["spread_basis"],
                  "opening_gap_pct":gap,
                  "spread_valid":spread is None or (math.isfinite(spread) and spread>=0),
                  "opening_gap_restriction_enabled":False,
                  "opening_gap_pct_is_diagnostic_only":True,
                  "average_turnover":str(precheck["average_turnover"]),
                  "adr_pct":str(adr_pct)}
                # Spread and opening gap remain visible diagnostics. Neither is
                # a standalone rejection: observed spread is charged in sizing
                # and net-RR economics; setup/runway validation decides the gap.
                if spread is not None and (not math.isfinite(spread) or spread<0):
                    symbol_skip_reasons[symbol]="INVALID_OBSERVED_SPREAD_PERCENT"
                    continue
                rs=precheck["relative_strength"]
                liq=_research_liquidity_score(precheck["average_turnover"],spread);adr=precheck["adr_score"]
                if adr is None:
                    symbol_skip_reasons[symbol]="ADR_SCORE_UNAVAILABLE"
                    continue
                # Keep every otherwise eligible configured candidate. Volume
                # provenance is already captured in its single canonical bundle;
                # RVOL is evaluated below before the one final ranking pass.
                sector=precheck["sector"]
                candidates.append({"symbol":symbol,"sector":sector,"liquidity_score":str(liq),
                  "adr_score":str(adr),"tod_rvol":"0",
                  "spread_pct":str(spread) if spread is not None else None,"price":str(price)})
                inputs[symbol]={"daily":daily,"quote":quote,"research_quote":research_quote,"m5":m5,"m15":m15,
                  "tod_rvol":None,"adr_abs":adr_abs,"adr_pct":adr_pct,"obstacles":obstacles,
                  "relative_strength":rs,"liquidity":liq,"gap_pct":gap,
                "current_session_validation":prepared.get("current_session_validation"),
                "historical_volume_baseline":prepared.get("historical_volume_baseline") or {}}
            except Exception as exc:
                _record_candidate_evaluation_error(
                    symbol, exc, validation_counts, validation_failures, symbol_skip_reasons)
    performance["candidate_evaluation_seconds"]=round(time.monotonic()-candidate_evaluation_started,3)
    ranking_validation_started=time.monotonic()
    # The candidate pool is bounded by the configured universe. Apply volume/RVOL
    # qualification before the single final ranking pass; do not pre-rank or shortlist.
    volume_check_started=time.monotonic()
    volume_checked_symbols=set()
    volume_verified_symbols=set()
    volume_verified_candidates=[]
    progress("WATCHLIST_VOLUME",
        f"Verifying current-session volume for {len(candidates)} eligible candidates before final ranking.")
    for watch_index, watch_row in enumerate(candidates, start=1):
        symbol=watch_row["symbol"]
        volume_checked_symbols.add(symbol)
        validation_counts["watchlist_volume_checked"]+=1
        volume_symbol_started=time.monotonic()
        progress("WATCHLIST_VOLUME",
            f"Volume verification {watch_index}/{len(candidates)} · {symbol}.")
        ctx=inputs[symbol]
        try:
            prepared_bundle=candidate_preparations.get(symbol, ({}, None))[0]
            # Canonical feed synchronization and volume provenance were
            # evaluated once by Data Feed preparation. Consume those results;
            # do not repeat the feed-sync check in Scanner.
            if prepared_bundle.get("current_session_cumulative_volume_valid") is not True:
                validation_counts["volume_unverified"]+=1
                stamps=list(prepared_bundle.get("volume_unverified_timestamps") or [])
                volume_diagnostics=list(prepared_bundle.get("current_5m_volume_diagnostics") or [])
                volume_reason=str(
                    prepared_bundle.get("current_session_cumulative_volume_reason")
                    or "SESSION_VOLUME_UNAVAILABLE"
                )
                symbol_skip_reasons[symbol]=volume_reason
                validation_failures.append({"symbol":symbol,"stage":"WATCHLIST_VOLUME_VERIFICATION",
                    "details":[{"reason":volume_reason,
                                "five_minute_volume_verified":prepared_bundle.get("current_5m_volume_verified") is True,
                                "five_minute_volume_unverified_timestamps":stamps,
                                "session_cumulative_volume":prepared_bundle.get("current_session_cumulative_volume"),
                                "session_cumulative_volume_timestamp":prepared_bundle.get("current_session_cumulative_volume_observation_timestamp"),
                                "session_cumulative_volume_quote_age_seconds":prepared_bundle.get("current_session_cumulative_volume_quote_age_seconds"),
                                "five_minute_volume_diagnostics":volume_diagnostics}]})
                continue
            volume_verified_symbols.add(symbol)
            validation_counts["watchlist_volume_verified"]+=1
            validation_counts["watchlist_rvol_checked"]+=1
            # Data Feed has already calculated the strict same-time RVOL
            # against the 20-session baseline for this exact feed generation.
            # Consume that immutable result instead of rebuilding the baseline.
            tod_rvol=prepared_bundle.get("time_of_day_rvol")
            ctx["rvol_diagnostics"]=prepared_bundle.get("time_of_day_rvol_diagnostics") or {}
            if tod_rvol is None:
                validation_counts["watchlist_rvol_failed"]+=1
                diagnostics=ctx["rvol_diagnostics"]
                diagnostic_reason=str(diagnostics.get("reason") or "UNKNOWN_RVOL_INTEGRITY_FAILURE")
                symbol_skip_reasons[symbol]="TIME_OF_DAY_RVOL_"+diagnostic_reason
                validation_counts["rvol_unavailable"]+=1
                validation_failures.append({"symbol":symbol,"stage":"WATCHLIST_RVOL",
                    "details":diagnostics or {"reason":diagnostic_reason}})
                continue
            ctx["tod_rvol"]=tod_rvol
            volume_verified_candidates.append({**watch_row,"tod_rvol":str(tod_rvol)})
        except Exception as exc:
            validation_counts["watchlist_volume_check_failed"]+=1
            symbol_skip_reasons[symbol]="WATCHLIST_VOLUME_CHECK_FAILED:"+type(exc).__name__
            validation_failures.append({"symbol":symbol,"stage":"WATCHLIST_VOLUME_VERIFICATION",
                "details":[{"reason":type(exc).__name__,"message":str(exc)[:160]}]})
        finally:
            symbol_scan_timings.setdefault(symbol, {})["watchlist_volume_verification"] = round(max(0.0,time.monotonic()-volume_symbol_started),4)
    performance["watchlist_volume_verification_seconds"]=round(time.monotonic()-volume_check_started,3)
    performance["candidate_pool_size"]=len(candidates)
    performance["watchlist_volume_checks"]=len(volume_checked_symbols)
    performance["watchlist_volume_verified"]=len(volume_verified_symbols)
    performance["watchlist_rvol_passed"]=len(volume_verified_candidates)
    progress("CANDIDATE_RANKING",
        f"Watchlist volume checks complete: {len(volume_verified_symbols)}/{len(candidates)} volume verified; {len(volume_verified_candidates)} also passed RVOL.")
    ranked=rank_candidates(volume_verified_candidates,limit=len(requested)) if volume_verified_candidates else []
    results=[]
    ranked_validation_items=[(
        row["symbol"], inputs[row["symbol"]]["m5"], inputs[row["symbol"]]["m15"],
        inputs[row["symbol"]].get("current_session_validation"),
        inputs[row["symbol"]].get("historical_volume_baseline"),
    ) for row in ranked]
    with ThreadPoolExecutor(max_workers=min(SCANNER_SYMBOL_WORKERS, len(ranked_validation_items)) or 1,
                            thread_name_prefix="tp-independent-validation") as pool:
        ranked_validation_results=list(pool.map(
            lambda item: (item[0], _safe_validate_ranked_candidate_inputs(
                item[0], item[1], item[2], local.date(), item[3], item[4])),
            ranked_validation_items))
    ranked_validation_by_symbol=dict(ranked_validation_results)
    decision_items=[]
    for row in ranked:
        symbol=row["symbol"]
        prepared=ranked_validation_by_symbol[symbol]
        if prepared.get("error"):
            continue
        if (market_gate_allowed and len(inputs[symbol]["m15"]) >= 30 and prepared["today"]
                and prepared["today_validation"]["valid"] and prepared["indicator_validation"]
                and prepared["indicator_validation"]["valid"]):
            decision_items.append((symbol, inputs[symbol]["m5"], inputs[symbol]["m15"], prepared,
                                   inputs[symbol], tick_sizes[symbol], regime,
                                   security_controls.get(symbol)))
    with ThreadPoolExecutor(max_workers=min(SCANNER_SYMBOL_WORKERS, len(decision_items)) or 1,
                            thread_name_prefix="tp-strategy-evaluation") as pool:
        decision_results=list(pool.map(
            lambda item: (item[0], _evaluate_ranked_candidate_decision(*item)), decision_items))
    decisions_by_symbol=dict(decision_results)
    for candidate_index,row in enumerate(ranked,start=1):
        symbol=row["symbol"]
        with _measure_symbol_stage(symbol_scan_timings, symbol, "independent_validation"):
            ctx=inputs[symbol]
            precheck=daily_precheck.get(symbol,{})
            progress("CANDIDATE_RANKING",
                f"Independent validation {candidate_index}/{len(ranked)} · {symbol}: checking required history, current-session candles and indicators.")
            try:
                m5=ctx["m5"]
                m15=ctx["m15"]
                prepared_validation=ranked_validation_by_symbol[symbol]
                if prepared_validation.get("error"):
                    validation_counts["candidate_evaluation_failed"] += 1
                    validation_failures.append({"symbol":symbol,"stage":"INDEPENDENT_VALIDATION",
                        "details":[{"reason":prepared_validation["error"]}]})
                    results.append({"symbol":symbol,"status":"REJECTED",
                        "reason":"INDEPENDENT_VALIDATION_FAILED: " + prepared_validation["error"]})
                    continue
                today=prepared_validation["today"]
                integrity=prepared_validation["integrity"]
                today_validation=prepared_validation["today_validation"]
                if len(m15)<30 or not today:
                    results.append({"symbol":symbol,"status":"REJECTED",
                        "reason":"INSUFFICIENT_REQUIRED_INTRADAY_HISTORY_OR_CURRENT_SESSION_CANDLES",
                        "integrity_diagnostic":integrity});continue
                if not integrity["valid"]:
                    # Repeat the feed-owned 20-session baseline gate at the
                    # independent decision boundary. The earlier RVOL ranking
                    # gate should already exclude this symbol; this second
                    # check prevents any inconsistent/stale candidate payload
                    # from reaching strategy evaluation.
                    validation_counts["volume_baseline_failed"] += 1
                    validation_failures.append({"symbol":symbol,"stage":"DATA_FEED_VOLUME_BASELINE",
                        "details":integrity})
                    results.append({"symbol":symbol,"status":"REJECTED",
                        "reason":"HISTORICAL_20_SESSION_VOLUME_BASELINE_INVALID",
                        "integrity_diagnostic":integrity})
                    continue
                if not today_validation["valid"]:
                    validation_counts["intraday_failed"]+=1
                    validation_failures.append({"symbol":symbol,"stage":"CURRENT_SESSION_CANDLES","details":today_validation["errors"]})
                    results.append({"symbol":symbol,"status":"REJECTED","reason":"CURRENT_SESSION_CANDLE_INTEGRITY_FAILED","validation":today_validation})
                    continue
                indicator_validation=prepared_validation["indicator_validation"]
                validation_counts["indicator_checked"]+=1
                for indicator_name, indicator_check in indicator_validation.get("checks",{}).items():
                    quality=indicator_quality.setdefault(indicator_name,{"pass":0,"fail":0,"unavailable":0})
                    quality[str(indicator_check.get("status","unavailable")).lower()]=quality.get(str(indicator_check.get("status","unavailable")).lower(),0)+1
                if not indicator_validation["valid"]:
                    validation_counts["indicator_failed"]+=1
                    validation_failures.append({"symbol":symbol,"stage":"INDICATORS","details":indicator_validation["checks"]})
                    results.append({"symbol":symbol,"status":"REJECTED","reason":"INDEPENDENT_INDICATOR_VALIDATION_FAILED","validation":indicator_validation})
                    continue
                if not market_gate_allowed:
                    gate_detail=regime.get("signal_gate") or {}
                    results.append({"symbol":symbol,"status":"REJECTED",
                        "reason":"MARKET_REGIME_BLOCKED",
                        "market_regime":market_regime_name,
                        "execution_blockers":list(gate_detail.get("block_reasons") or ["MARKET_ENTRIES_NOT_ALLOWED"]),
                        "score":None,"entry_authorized":False})
                    continue
                decision=decisions_by_symbol.get(symbol,{"error":"PARALLEL_DECISION_RESULT_MISSING"})
                if decision.get("error"):
                    raise ValueError(decision["error"])
                result=decision["result"]
                decision_validation=decision["decision_validation"]
                validation_counts["decision_validation_checked"]+=1
                if result.get("status")=="SIGNAL":
                    validation_counts["decision_checked"]+=1
                    if not decision_validation["valid"]:
                        validation_counts["decision_failed"]+=1
                        validation_failures.append({"symbol":symbol,"stage":"SIGNAL_DECISION","details":decision_validation})
                        results.append({"symbol":symbol,"status":"REJECTED","reason":"INDEPENDENT_SIGNAL_DECISION_VALIDATION_FAILED",
                            "validation":decision_validation})
                        continue
                    trigger_close=epoch_datetime(result["trigger_bar_timestamp"])+timedelta(minutes=5)
                    trigger_window_open = session_policy(trigger_close)["new_entries_allowed_by_clock"]
                    if not trigger_window_open:
                        blockers=[]
                        if not trigger_window_open:
                            blockers.append("TRIGGER_BAR_CLOSE_OUTSIDE_ENTRY_WINDOW")
                        result={"symbol":symbol,"side":result.get("side"),"status":"WATCHLIST_ONLY",
                            "reason":"Setup retained for research because its trigger bar closed outside the entry window.",
                            "execution_blockers":blockers,"score":result.get("score"),
                            "module_scores":result.get("module_scores",{}),"indicators":result.get("indicators",{}),
                            "risk_checks":result.get("risk_checks",{}),"setup_diagnostics":result.get("setup_diagnostics",{}),
                            "trigger_bar_timestamp":result.get("trigger_bar_timestamp"),
                            "entry_reference":result.get("entry_reference"),"stop_loss":result.get("stop_loss"),
                            "target_price":result.get("target_price"),"one_r":result.get("one_r"),
                            "runway_r":result.get("runway_r")}
                # Estimate net economics only when the operator has configured paper capital.
                if result.get("status") in {"SIGNAL", "WATCHLIST_ONLY"} and all(
                        result.get(k) is not None for k in ("entry_reference", "stop_loss", "target_price")):
                    starting_capital = get_starting_capital()
                    if starting_capital is None:
                        result = {"symbol": symbol, "side": result.get("side"), "status": "WATCHLIST_ONLY",
                            "reason": "PAPER_CAPITAL_NOT_CONFIGURED",
                            "execution_blockers": ["PAPER_CAPITAL_NOT_CONFIGURED"],
                            "score": result.get("score"), "module_scores": result.get("module_scores", {}),
                            "indicators": result.get("indicators", {}), "risk_checks": result.get("risk_checks", {}),
                            "setup_diagnostics": result.get("setup_diagnostics", {}),
                            "trigger_bar_timestamp": result.get("trigger_bar_timestamp")}
                    else:
                        estimate = size_quantity_for_risk(
                            equity=starting_capital, entry_price=result["entry_reference"],
                            stop_price=result["stop_loss"], side=result["side"],
                            risk_pct=RISK_PER_TRADE_PCT,
                            available_funds=(starting_capital * CASH_UTILIZATION_CAP / Decimal(MAX_OPEN_POSITIONS)),
                            leverage_factor=MIS_MAX_LEVERAGE,
                            spread_pct=ctx["research_quote"]["spread_pct"], entry_price_is_executable=False)
                        if estimate["quantity"] > 0:
                            economics = round_trip_net_reward_risk(
                                entry_price=result["entry_reference"], stop_price=result["stop_loss"],
                                target_price=result["target_price"], quantity=estimate["quantity"], side=result["side"],
                                spread_pct=ctx["research_quote"]["spread_pct"], entry_price_is_executable=False)
                            result["cost_economics"] = {**economics, "estimated_quantity":estimate["quantity"],
                                "sizing_risk_budget_rupees":estimate["risk_budget_rupees"],
                                "estimated_stop_risk_rupees":estimate["estimated_stop_risk_rupees"],
                                "entry_price_basis":"COMPLETED_5M_CANDLE_CLOSE", "slippage_included":False}
                            if result.get("status") == "SIGNAL" and Decimal(economics["net_reward_risk"]) < MINIMUM_REWARD_RISK:
                                result = {"symbol":symbol, "side":result["side"], "status":"REJECTED",
                                    "reason":"NET_REWARD_RISK_BELOW_PHASE_1_MINIMUM",
                                    "cost_economics":result["cost_economics"], "score":result.get("score"),
                                    "module_scores":result.get("module_scores",{}),"indicators":result.get("indicators",{}),
                                    "risk_checks":result.get("risk_checks",{}),"setup_diagnostics":result.get("setup_diagnostics",{}),
                                    "trigger_bar_timestamp":result.get("trigger_bar_timestamp")}
                        elif result.get("status") == "SIGNAL":
                            result = {"symbol":symbol, "side":result.get("side"), "status":"REJECTED",
                                "reason":"COST_INCLUSIVE_RISK_SIZING_RETURNED_ZERO", "cost_economics":estimate,
                                "score":result.get("score"),"module_scores":result.get("module_scores",{}),
                                "indicators":result.get("indicators",{}),"risk_checks":result.get("risk_checks",{}),
                                "setup_diagnostics":result.get("setup_diagnostics",{}),
                                "trigger_bar_timestamp":result.get("trigger_bar_timestamp")}
                result.update({"scan_observed_bar_timestamp":m5[-1]["timestamp"] if m5 else None,
                  "research_spread_basis":ctx["research_quote"]["spread_basis"],
                  "execution_quote_ready":ctx["research_quote"]["execution_quote_ready"],
                  "relative_strength_available":precheck.get("relative_strength_available", False),
                  "relative_strength_reason":precheck.get("relative_strength_reason"),
                  "source":"FYERS_STARTUP_HISTORY_CACHE_AND_WEBSOCKET","sector":row["sector"],
                  "composite_universe_score":row["composite_score"],"opening_gap_pct":str(ctx["gap_pct"]),
                  "tick_size":str(tick_sizes[symbol]),
                  "validation":{"status":"PASS","daily_candles":"PASS","intraday_candles":"PASS",
                    "indicators":indicator_validation,"decision":decision_validation}})
                results.append(result)
                progress("CANDIDATE_RANKING",
                    f"Independent validation {candidate_index}/{len(ranked)} · {symbol}: completed ({result.get('status', 'DECIDED')}).")
            except Exception as exc:
                results.append({"symbol":symbol,"status":"REJECTED",
                    "reason":type(exc).__name__ + ": " + str(exc)[:180],"source":"FYERS"})
                progress("CANDIDATE_RANKING",
                    f"Independent validation {candidate_index}/{len(ranked)} · {symbol}: rejected ({str(exc)[:100]}).")
    ranked_symbols={row["symbol"] for row in ranked}
    result_symbols={row.get("symbol") for row in results}
    for symbol in requested:
        if symbol not in result_symbols:
            reason=symbol_skip_reasons.get(symbol)
            if symbol in ranked_symbols:
                reason=reason or "RANKED_CANDIDATE_DID_NOT_PRODUCE_A_FINAL_RESULT"
            elif not reason:
                reason="NOT_SELECTED_BY_SECTOR_CAP_OR_CANDIDATE_RANKING"
            symbol_skip_reasons.setdefault(symbol,reason)
            results.append({"symbol":symbol,"status":"SKIPPED","reason":reason,
                "source":"FYERS_RESEARCH_COVERAGE","entry_authorized":False})
    for symbol in missing_ticks:
        symbol_skip_reasons[symbol]="SYMBOL_MISSING_FROM_ACTIVE_FYERS_INSTRUMENT_MASTER"
        results.append({"symbol":symbol,"status":"SKIPPED",
            "reason":symbol_skip_reasons[symbol],
            "source":"FYERS_INSTRUMENT_MASTER","entry_authorized":False})
    validation_counts["ranked_candidates"]=len(ranked)
    validation_counts["breadth_missing"]=max(0,20-breadth_observations)
    validation_counts["daily_not_checked"]=max(0,len(requested)-validation_counts["daily_checked"])
    validation_counts["intraday_not_checked"]=max(0,len(daily_items)-validation_counts["intraday_checked"])
    validation_counts["decision_validation_not_checked"]=max(0,len(ranked)-validation_counts["decision_validation_checked"])
    validation_counts["indicator_not_checked"]=max(0,len(ranked)-validation_counts["indicator_checked"])
    if validation_counts["daily_not_checked"]:
        validation_failures.append({"stage":"DAILY_HISTORY_COVERAGE","details":[{"reason":"NOT_ALL_REQUESTED_DAILY_SERIES_VALIDATED","requested":len(requested),"checked":validation_counts["daily_checked"]}]})
    if validation_counts["intraday_not_checked"]:
        validation_failures.append({"stage":"INTRADAY_HISTORY_COVERAGE","details":[{"reason":"NOT_ALL_DAILY_PREFILTERED_SYMBOLS_CHECKED_INTRADAY","intraday_eligible":len(daily_items),"checked":validation_counts["intraday_checked"]}]})
    if validation_counts["decision_validation_not_checked"]:
        validation_failures.append({"stage":"DECISION_VALIDATION_COVERAGE","details":[{"reason":"NOT_ALL_RANKED_CANDIDATES_DECISION_VALIDATED","ranked":len(ranked),"checked":validation_counts["decision_validation_checked"]}]})
    if validation_counts["indicator_not_checked"]:
        validation_failures.append({"stage":"INDICATOR_COVERAGE","details":[{"reason":"NOT_ALL_RANKED_CANDIDATES_INDICATORS_VERIFIED","ranked":len(ranked),"checked":validation_counts["indicator_checked"]}]})
    validation_total=validation_counts["daily_checked"]+validation_counts["intraday_checked"]+validation_counts["watchlist_volume_checked"]+validation_counts["watchlist_rvol_checked"]+validation_counts["indicator_checked"]+validation_counts["decision_validation_checked"]
    validation_failed=validation_counts["daily_failed"]+validation_counts["daily_not_checked"]+validation_counts["intraday_failed"]+validation_counts["intraday_stale"]+validation_counts["intraday_not_checked"]+validation_counts["indicator_failed"]+validation_counts["decision_failed"]+validation_counts["decision_validation_not_checked"]+validation_counts["indicator_not_checked"]+validation_counts["rvol_unavailable"]+validation_counts["volume_unverified"]+validation_counts["volume_baseline_failed"]+validation_counts["watchlist_volume_check_failed"]+validation_counts["research_quote_unavailable"]+validation_counts["daily_prefilter_data_failed"]+validation_counts["candidate_evaluation_failed"]+validation_counts["feed_sync_failed"]
    ranked_symbols={row["symbol"] for row in ranked}
    final_ranked_symbols={row.get("symbol") for row in results if row.get("symbol")}
    # Completeness applies only to candidates that actually had enough clean
    # data to enter ranking. Missing universe members and per-symbol rejections
    # are recorded below but do not invalidate other symbols' decisions.
    coverage_complete=ranked_symbols.issubset(final_ranked_symbols)
    validation_status=_scan_validation_status(validation_failed,coverage_complete)
    scan_validation={"status":validation_status,
      "counts":validation_counts,"indicator_checks":indicator_quality,"failure_count":len(validation_failures),
      "failure_scope":"PER_SYMBOL_DIAGNOSTICS_ONLY",
      "failure_samples":validation_failures[:10],"checks_performed":validation_total,
      "method":"OHLCV_TIMESTAMP_CANONICAL_FEED_SYNC_AND_INDEPENDENT_DECIMAL_DECISION_VALIDATION",
      "entry_authorized":False}
    performance["ranking_and_validation_seconds"]=round(time.monotonic()-ranking_validation_started,3)
    performance["total_scan_seconds"]=round(time.monotonic()-scan_started_monotonic,3)
    performance["history_fetch_mode"]="DAILY_CACHE_ONLY_INTRADAY_CANDLE_STORE"
    performance["symbol_processing_concurrency"]={"max_workers":min(SCANNER_SYMBOL_WORKERS,max(len(candidate_prep_items),len(ranked_validation_items),len(decision_items))) or 1,
        "candidate_preparation_workers":min(SCANNER_SYMBOL_WORKERS,len(candidate_prep_items)) or 1,
        "independent_validation_workers":min(SCANNER_SYMBOL_WORKERS,len(ranked_validation_items)) or 1,
        "strategy_evaluation_workers":min(SCANNER_SYMBOL_WORKERS,len(decision_items)) or 1,
        "execution_checks":"SEQUENTIAL"}
    performance["parallelism_model"]="BOUNDED_PER_SYMBOL_WORKERS_WITH_ORDERED_RESULTS"
    # Capture the exact point-in-time inputs and decisions used by this scan.
    # The append-only store is best-effort and never participates in any gate.
    try:
        from services.market_sample_store import capture_history_sample, capture_scan_sample
        sample_observed_at = datetime.now(timezone.utc)
        history_sample_refs = []

        def _record_history_ref(symbol, resolution, candles, source, requested_days):
            if not candles:
                return
            reference = capture_history_sample(
                symbol, resolution, candles, source=source,
                requested_days=requested_days, observed_at=sample_observed_at)
            if reference.get("sample_id"):
                history_sample_refs.append({
                    "symbol": symbol, "resolution": resolution,
                    "sample_id": reference["sample_id"],
                    "stored": reference.get("stored", False),
                })

        for symbol, daily_rows in daily_by_symbol.items():
            _record_history_ref(symbol, "D", daily_rows, "SCANNER_INPUT", 35)
        for symbol, candidate_input in inputs.items():
            _record_history_ref(
                symbol, "5", candidate_input.get("m5") or [],
                "CANDLE_STORE_READ_ONLY", 23,
            )
        _record_history_ref("NSE:NIFTY50-INDEX", "5", index5, "CANDLE_STORE_READ_ONLY", 20)
        _record_history_ref("NSE:NIFTY50-INDEX", "15", index15, "CANDLE_STORE_READ_ONLY", 20)
        _record_history_ref("NSE:INDIAVIX-INDEX", "5", vix5, "CANDLE_STORE_READ_ONLY", 20)
        _record_history_ref("NSE:NIFTY50-INDEX", "D", index_daily, "SCANNER_INPUT", 35)
        _record_history_ref("NSE:INDIAVIX-INDEX", "D", vix_daily, "SCANNER_INPUT", 35)
        capture_scan_sample({
            "scan_started_at": now.isoformat(),
            "symbols_requested": requested,
            "history_sample_refs": history_sample_refs,
            "quotes": quote_map,
            "intraday_candle_store_failures": {
                symbol: str(prepared.get("reason") or prepared.get("status") or "PREPARATION_FAILED")[:200]
                for symbol, (prepared, _elapsed) in candidate_preparations.items()
                if prepared.get("status") != "READY"
            },
            "candidate_features": {
                symbol: {key: value for key, value in ctx.items()
                         if key not in {"daily", "m5", "quote"}}
                for symbol, ctx in inputs.items()
            },
            "market_regime": regime,
            "scan_validation": scan_validation,
            "validation_failures": validation_failures,
            "symbol_skip_reasons": symbol_skip_reasons,
            "decisions": results,
            "performance": performance,
            "entry_authorized": False,
            "live_orders_enabled": False,
        }, observed_at=datetime.now(timezone.utc))
    except Exception:
        # Evidence capture is intentionally fail-open for research availability;
        # it cannot authorize, block, or alter a paper decision.
        pass
    # Publish one explicit stage record for every requested symbol. Values are
    # sourced only from evidence observed during this scan; unreached stages
    # remain NOT_REACHED rather than being represented as zero or passed.
    candidate_by_symbol={row["symbol"]:row for row in candidates}
    verified_by_symbol={row["symbol"]:row for row in volume_verified_candidates}
    ranked_by_symbol={row["symbol"]:row for row in ranked}
    outcome_by_symbol={row.get("symbol"):row for row in results if row.get("symbol")}
    failures_by_symbol={}
    for failure in validation_failures:
        failed_symbol=failure.get("symbol")
        if failed_symbol:
            failures_by_symbol.setdefault(failed_symbol,[]).append({
                "stage":failure.get("stage"),"details":failure.get("details")})
    daily_item_symbols={symbol for symbol,_ in daily_items}
    candidate_symbols={row["symbol"] for row in candidates}
    symbol_diagnostics={}
    for diagnostic_symbol in requested_universe:
        daily_rows=daily_by_symbol.get(diagnostic_symbol)
        ctx=inputs.get(diagnostic_symbol)
        observation=candidate_observations.get(diagnostic_symbol) or {}
        outcome=outcome_by_symbol.get(diagnostic_symbol)
        reason=symbol_skip_reasons.get(diagnostic_symbol) or (outcome or {}).get("reason")
        selected=diagnostic_symbol in candidate_by_symbol
        checked=diagnostic_symbol in volume_checked_symbols
        volume_verified=diagnostic_symbol in volume_verified_symbols
        rvol_passed=diagnostic_symbol in verified_by_symbol
        is_ranked=diagnostic_symbol in ranked_by_symbol
        decision_result = (decisions_by_symbol.get(diagnostic_symbol) or {}).get("result") or {}
        setup_diagnostics = (
            (outcome or {}).get("setup_diagnostics")
            or decision_result.get("setup_diagnostics")
            or {}
        )
        stage_records={
            "daily_history":{
                "status":"PASSED" if daily_rows else ("FAILED" if reason else "NOT_REACHED"),
                "candle_count":len(daily_rows) if daily_rows is not None else None,
                "latest_timestamp":daily_rows[-1].get("timestamp") if daily_rows else None,
                "reason":None if daily_rows else reason},
            "daily_prefilter":{
                "status":"PASSED" if diagnostic_symbol in daily_item_symbols else
                    ("FAILED" if daily_rows else "NOT_REACHED"),
                "average_turnover":str((daily_precheck.get(diagnostic_symbol) or {}).get("average_turnover"))
                    if (daily_precheck.get(diagnostic_symbol) or {}).get("average_turnover") is not None else None,
                "minimum_average_turnover":None,"turnover_hard_floor_enabled":False,
                "average_daily_range":(daily_precheck.get(diagnostic_symbol) or {}).get("adr_abs"),
                "average_daily_range_pct":(daily_precheck.get(diagnostic_symbol) or {}).get("adr_pct"),
                "volatility_floor_pct":None,"volatility_filter_enabled":False,
                "sector_classified":(daily_precheck.get(diagnostic_symbol) or {}).get("sector_classified"),
                "reason":None if diagnostic_symbol in daily_item_symbols else reason},
            "intraday_history":{
                **_scanner_stage_diagnostic(
                    reached=diagnostic_symbol in daily_item_symbols,
                    passed=bool(observation and observation.get("price_valid") is True and observation.get("spread_valid") is True),
                    reason=reason or ("INTRADAY_OBSERVATION_OR_PRICE_VALIDATION_FAILED" if diagnostic_symbol in daily_item_symbols else None),
                ),
                **observation,
                "price_status":"VALID" if observation.get("price_valid") is True else ("INVALID" if "price_valid" in observation else "NOT_REACHED"),
                "spread_status":"OBSERVED" if observation.get("spread_basis")=="OBSERVED" else ("UNAVAILABLE" if observation else "NOT_REACHED"),
                "opening_gap_status":"DIAGNOSTIC_ONLY" if "opening_gap_pct" in observation else "NOT_REACHED",
                "opening_gap_is_rejection_gate":False},
            "candidate_eligibility":_scanner_stage_diagnostic(
                reached=bool(observation),
                passed=selected,
                reason=None if selected else (reason or "CANDIDATE_NOT_ELIGIBLE"),
                liquidity_score=candidate_by_symbol.get(diagnostic_symbol,{}).get("liquidity_score"),
                adr_score=candidate_by_symbol.get(diagnostic_symbol,{}).get("adr_score"),
                price=candidate_by_symbol.get(diagnostic_symbol,{}).get("price"),
                sector=candidate_by_symbol.get(diagnostic_symbol,{}).get("sector"),
            ),
            "volume_verification":{
                "status":"VERIFIED" if volume_verified else ("FAILED" if checked else "NOT_REACHED"),
                "checked":checked,
                "unverified_timestamps":next((item.get("details", [{}])[0].get("five_minute_volume_unverified_timestamps")
                    for item in failures_by_symbol.get(diagnostic_symbol,[])
                    if item.get("stage")=="WATCHLIST_VOLUME_VERIFICATION" and item.get("details")),None),
                "five_minute_volume_diagnostics":next((item.get("details", [{}])[0].get("five_minute_volume_diagnostics")
                    for item in failures_by_symbol.get(diagnostic_symbol,[])
                    if item.get("stage")=="WATCHLIST_VOLUME_VERIFICATION" and item.get("details")),None),
                "reason":None if volume_verified else (reason if checked else "NOT_SELECTED_FOR_WATCHLIST_VOLUME_CHECK")},
            "rvol":{
                "status":"PASSED" if rvol_passed else ("FAILED" if volume_verified else "NOT_REACHED"),
                "value":ctx.get("tod_rvol") if ctx else None,
                "diagnostics":ctx.get("rvol_diagnostics") if ctx else None,
                "reason":None if rvol_passed else reason},
            "final_ranking":{
                "status":"RANKED" if is_ranked else ("NOT_RANKED" if rvol_passed else "NOT_REACHED"),
                "rank":next((i for i,row in enumerate(ranked,1) if row["symbol"]==diagnostic_symbol),None),
                "composite_score":ranked_by_symbol.get(diagnostic_symbol,{}).get("composite_score"),
                "reason":None if is_ranked else (reason or ("RANKING_NOT_COMPLETED" if rvol_passed else "NOT_REACHED"))},
            "independent_validation":_scanner_stage_diagnostic(
                reached=is_ranked,
                passed=bool(ranked_validation_by_symbol.get(diagnostic_symbol)
                    and not ranked_validation_by_symbol[diagnostic_symbol].get("error")
                    and len(ctx.get("m15", [])) >= 30
                    and ranked_validation_by_symbol[diagnostic_symbol].get("today")
                    and ranked_validation_by_symbol[diagnostic_symbol].get("today_validation", {}).get("valid")
                    and ranked_validation_by_symbol[diagnostic_symbol].get("indicator_validation", {}).get("valid")) if ctx else False,
                reason=next((str(item.get("details")) for item in failures_by_symbol.get(diagnostic_symbol,[])
                             if item.get("stage") in {"INDEPENDENT_VALIDATION","CURRENT_SESSION_CANDLES","INDICATORS"}),
                            (ranked_validation_by_symbol.get(diagnostic_symbol) or {}).get("error") or reason),
                required_15m_candles=30,
                observed_15m_candles=len(ctx.get("m15", [])) if ctx else None,
                current_session_validation=(ranked_validation_by_symbol.get(diagnostic_symbol) or {}).get("today_validation"),
                indicator_validation=(ranked_validation_by_symbol.get(diagnostic_symbol) or {}).get("indicator_validation"),
            ),
            "strategy_evaluation":_scanner_stage_diagnostic(
                reached=diagnostic_symbol in decisions_by_symbol,
                passed=bool(diagnostic_symbol in decisions_by_symbol and not (decisions_by_symbol.get(diagnostic_symbol) or {}).get("error") and isinstance((decisions_by_symbol.get(diagnostic_symbol) or {}).get("result"), dict)),
                reason=(decisions_by_symbol.get(diagnostic_symbol) or {}).get("error"),
                result_status=((decisions_by_symbol.get(diagnostic_symbol) or {}).get("result") or {}).get("status"), outcome_explanation="PASSED means evaluation executed without error; result_status records SIGNAL or NO_SIGNAL.",
            ),
            "strategy_setup":_scanner_stage_diagnostic(
                reached=diagnostic_symbol in decisions_by_symbol,
                passed=(outcome or {}).get("status") == "SIGNAL",
                reason=((outcome or {}).get("reason")
                        or (((decisions_by_symbol.get(diagnostic_symbol) or {}).get("result") or {}).get("reason"))),
                failed_stage=(((outcome or {}).get("setup_diagnostics") or {}).get("failed_stage")
                              or ((((decisions_by_symbol.get(diagnostic_symbol) or {}).get("result") or {}).get("setup_diagnostics") or {}).get("failed_stage"))),
                setup_diagnostics=((outcome or {}).get("setup_diagnostics")
                                   or (((decisions_by_symbol.get(diagnostic_symbol) or {}).get("result") or {}).get("setup_diagnostics"))),
            ),
            "setup_window":_scanner_stage_diagnostic(
                reached=diagnostic_symbol in decisions_by_symbol,
                passed=setup_diagnostics.get("windows_tested", 0) > 0,
                reason=setup_diagnostics.get("failure_reason") or setup_diagnostics.get("reason") or
                    "NO_COMPLETE_IMPULSE_PULLBACK_TRIGGER_WINDOW",
                windows_tested=setup_diagnostics.get("windows_tested", 0),
            ),
            "impulse":_scanner_stage_diagnostic(
                reached=setup_diagnostics.get("windows_tested", 0) > 0,
                passed=setup_diagnostics.get("directional_impulses", 0) > 0,
                reason=", ".join(_setup_stage_failure_reasons(setup_diagnostics, "IMPULSE")) or
                    "NO_VALID_DIRECTIONAL_IMPULSE",
                directional_impulses=setup_diagnostics.get("directional_impulses", 0),
            ),
            "pullback":_scanner_stage_diagnostic(
                reached=setup_diagnostics.get("directional_impulses", 0) > 0,
                passed=setup_diagnostics.get("pullbacks_in_range", 0) > 0,
                reason=", ".join(_setup_stage_failure_reasons(setup_diagnostics, "PULLBACK_RETRACEMENT")) or
                    "NO_PULLBACK_WITHIN_CONFIGURED_RANGE",
                pullbacks_in_range=setup_diagnostics.get("pullbacks_in_range", 0),
            ),
            "trigger_confirmation":_scanner_stage_diagnostic(
                reached=setup_diagnostics.get("pullbacks_in_range", 0) > 0,
                passed=setup_diagnostics.get("valid_triggers", 0) > 0,
                reason=", ".join(_setup_stage_failure_reasons(
                    setup_diagnostics, "TRIGGER_CONFIRMATION")) or
                    ("NO_DIRECTIONAL_TRIGGER_CANDLE" if setup_diagnostics.get("directional_trigger_bars", 0) == 0
                     else "TRIGGER_CONFIRMATION_CHECKS_FAILED"),
                directional_trigger_bars=setup_diagnostics.get("directional_trigger_bars", 0),
                valid_triggers=setup_diagnostics.get("valid_triggers", 0),
                failed_checks=_setup_stage_failure_reasons(setup_diagnostics, "TRIGGER_CONFIRMATION"),
            ),
            "score_validation":_scanner_stage_diagnostic(
                reached=setup_diagnostics.get("valid_triggers", 0) > 0,
                passed=setup_diagnostics.get("score_passes", 0) > 0,
                reason=", ".join(_setup_stage_failure_reasons(setup_diagnostics, "SCORE_VALIDATION")) or
                    "TRIGGER_SCORE_BELOW_MINIMUM",
                score_passes=setup_diagnostics.get("score_passes", 0),
            ),
            "stop_and_runway":_scanner_stage_diagnostic(
                reached=setup_diagnostics.get("score_passes", 0) > 0,
                passed=setup_diagnostics.get("runway_passes", 0) > 0,
                reason=", ".join(
                    _setup_stage_failure_reasons(setup_diagnostics, "STOP_AND_RUNWAY") +
                    _setup_stage_failure_reasons(setup_diagnostics, "STOP_DISTANCE") +
                    _setup_stage_failure_reasons(setup_diagnostics, "RUNWAY")
                ) or (setup_diagnostics.get("failure_reason") or
                    ("STOP_DISTANCE_LIMIT_FAILED" if setup_diagnostics.get("stop_distance_failures", 0) > 0 and setup_diagnostics.get("runway_failures", 0) == 0
                     else "MINIMUM_RUNWAY_NOT_MET" if setup_diagnostics.get("runway_failures", 0) > 0 and setup_diagnostics.get("stop_distance_failures", 0) == 0
                     else "STOP_DISTANCE_AND_RUNWAY_CHECKS_FAILED" if setup_diagnostics.get("stop_distance_failures", 0) > 0 and setup_diagnostics.get("runway_failures", 0) > 0
                     else (outcome or {}).get("reason") or decision_result.get("reason"))),
                stop_distance_failures=setup_diagnostics.get("stop_distance_failures", 0),
                runway_failures=setup_diagnostics.get("runway_failures", 0),
                runway_passes=setup_diagnostics.get("runway_passes", 0),
            ),
            "final_outcome":{
                "status":(outcome or {}).get("status","DIAGNOSTIC_ONLY"),
                "reason":(outcome or {}).get("reason") or reason,
                "score":(outcome or {}).get("score"),
                "side":(outcome or {}).get("side"),
                "trigger_bar_timestamp":(outcome or {}).get("trigger_bar_timestamp"),
                "entry_blockers":(outcome or {}).get("execution_blockers") or [],
                "module_scores":(outcome or {}).get("module_scores"),
                "indicators":(outcome or {}).get("indicators"),
                "setup_diagnostics":(outcome or {}).get("setup_diagnostics"),
                "risk_checks":(outcome or {}).get("risk_checks"),
                "validation":(outcome or {}).get("validation"),
                "entry_reference":(outcome or {}).get("entry_reference"),
                "stop_loss":(outcome or {}).get("stop_loss"),
                "target_price":(outcome or {}).get("target_price")},
        }
        symbol_diagnostics[diagnostic_symbol]={
            "symbol":diagnostic_symbol,"stages":stage_records,
            "outcome":outcome or {"status":"DIAGNOSTIC_ONLY","reason":reason or "NO_FINAL_OUTCOME"},
            "validation_failures":failures_by_symbol.get(diagnostic_symbol,[]),
            "timings_seconds":symbol_scan_timings.get(diagnostic_symbol,{})}
    volume_not_checked=max(0,len(candidates)-len(volume_checked_symbols))
    feed_sync_failures=validation_counts["feed_sync_failed"]
    feed_sync_checks=sum(1 for item in candidate_preparations.values()
                         if item[0].get("status") in {"READY","FEED_SYNC_FAILED"})
    preload_state = _scanner_history_preload_snapshot()
    return {"status":"RESEARCH_ONLY","source":"FYERS_HYBRID_CANONICAL_FEED_AND_QUOTES",
      "data_feed":{"model":"STARTUP_FYERS_REST_HISTORY_PRELOAD_PLUS_WEBSOCKET_CANONICAL_1M_DERIVED_5M_15M",
        "scanner_candle_source":"PRELOADED_SQLITE_PRIOR_SESSION_HISTORY_PLUS_CANONICAL_LOCAL_CURRENT_SESSION_CANDLES",
        "live_5m_15m_volume_source":"SAME_LOCAL_1M_AGGREGATION",
        "rest_role":"STARTUP_PRELOAD_ONLY; ZERO_SCANNER_REST_REQUESTS",
        "feed_sync_status":("NOT_CHECKED" if feed_sync_checks == 0 else
                            "DEGRADED" if feed_sync_failures else "VALIDATED"),
        "feed_sync_checks":feed_sync_checks,"feed_sync_failures":feed_sync_failures,
        "entry_authorized":False,"live_orders_enabled":False},
      "market_regime":regime,
      "market_context_diagnostics":performance.get("market_context_cache_errors",{}),
      "history_preload":preload_state,
      "scan_performance":performance,
      "symbol_scan_timings":symbol_scan_timings,
      "symbol_diagnostics":symbol_diagnostics,
      "scan_validation":{**scan_validation,
        "per_symbol_failures_are_isolated":True,
        "unavailable_symbols_block_scan":False},
      "execution_gate":{"status":"BLOCKED" if execution_blockers else "PER_SYMBOL_CHECKS",
        "blockers":execution_blockers,"entry_authorized":False,"live_orders_enabled":False},
      "breadth":{"advancers":breadth_up,"decliners":breadth_down,"live_observations":breadth_observations,"source":"FYERS_LTP_VS_PRIOR_COMPLETED_DAILY_CLOSE"},
      "universe_requested":len(requested_universe),"universe_scanned":len(requested),
      "universe_ranked":len(ranked),
      "scan_coverage":{"requested":len(requested_universe),"eligible_symbols":len(requested),
        "requested_symbols":requested_universe,"instrument_master_missing_symbols":missing_ticks,
        "daily_valid":len(daily_by_symbol),"daily_validated":validation_counts["daily_checked"],
        "fresh_breadth":breadth_observations,"breadth_execution_minimum":20,
        "breadth_missing_symbols":breadth_missing_symbols,
        "breadth_status":"READY" if not breadth_execution_limited else ("PARTIAL" if breadth_observations else "UNAVAILABLE"),
        "current_session_index_15m_available":bool(current_session_15m),
        "intraday_checked":validation_counts["intraday_checked"],
        "intraday_eligible":len(daily_items),
        "intraday_prefiltered":performance.get("daily_prefiltered_symbols",0),
        "candidate_pool":len(candidates),
        "candidate_pool_size":len(candidates),
        "candidate_pool_symbols":[row["symbol"] for row in candidates],
        "watchlist_volume_checks":len(volume_checked_symbols),
        "watchlist_volume_not_checked":volume_not_checked,
        "watchlist_volume_verified":len(volume_verified_symbols),
        "watchlist_volume_failed":max(0,len(volume_checked_symbols)-len(volume_verified_symbols)),
        "watchlist_rvol_passed":len(volume_verified_candidates),
        "symbol_diagnostics_count":len(symbol_diagnostics),
        "ranked_candidates":len(ranked),"final_symbol_outcomes":len(results),
        "skipped_symbols":sum(1 for row in results if row.get("status")=="SKIPPED"),
        "research_only_quote_assumptions":sum(1 for ctx in inputs.values() if not ctx["research_quote"]["execution_quote_ready"]),
        "final_symbol_outcomes":len(results),
        "outcome_symbols":[row.get("symbol") for row in results if row.get("symbol")],
        "symbol_skip_reasons":dict(symbol_skip_reasons),
        "skip_reasons":{key:sum(1 for value in symbol_skip_reasons.values() if value==key)
            for key in sorted(set(symbol_skip_reasons.values()))}},
      "watchlist_only_count":sum(1 for row in results if row.get("status")=="WATCHLIST_ONLY"),
      "sector_cap":None,"sector_cap_enabled":False,"entry_authorized":False,"live_orders_enabled":False,
      "margin_and_mis_leverage":"PAPER_MIS_4X_CEILING_BROKER_MARGIN_NOT_VERIFIED","exchange_calendar":calendar.get("path"),"exchange_calendar_available":calendar_available,"instrument_master":master["path"],"signals":results,
      "warning":"Scanner uses live FYERS data and point-in-time filters. It remains research-only until margin/leverage, holiday calendar, costs and validation gates are independently verified."}


def _persist_research_scan_decisions(result: dict) -> dict:
    """Persist explainable research outcomes without authorizing or opening positions."""
    from core.journal import append_event
    signals=result.get("signals") or []
    if not signals:
        append_event("STRATEGY_SCAN_SUMMARY",{
            "status":result.get("status","UNKNOWN"),
            "reason":result.get("reason") or result.get("detail") or "NO_SCAN_CANDIDATES",
            "source":result.get("source","FYERS"),
            "mode":"RESEARCH_ONLY",
            "entry_authorized":False,
            "live_orders_enabled":False,
            "scan_validation":result.get("scan_validation",{}),
        })
        return {"persisted_decisions":0,"persisted_summary":True}
    for signal in signals:
        append_event("STRATEGY_SCAN_DECISION",{
            "symbol":signal.get("symbol"),
            "status":signal.get("status","UNKNOWN"),
            "reason":signal.get("reason") or ("SIGNAL_CANDIDATE" if signal.get("status")=="SIGNAL" else "NO_REASON_RECORDED"),
            "side":signal.get("side"),
            "score":signal.get("score"),
            "module_scores":signal.get("module_scores",{}),
            "indicators":signal.get("indicators",{}),
            "setup_diagnostics":signal.get("setup_diagnostics",{}),
            "validation":signal.get("validation",{}),
            "risk_checks":signal.get("risk_checks",{}),
            "trigger_bar_timestamp":signal.get("trigger_bar_timestamp"),
            "market_regime":(result.get("market_regime") or {}).get("regime"),
            "source":"FYERS",
            "mode":"RESEARCH_ONLY",
            "entry_authorized":False,
            "live_orders_enabled":False,
        })
    return {"persisted_decisions":len(signals),"persisted_summary":False}


@router.get("/historical-validation/status")
def historical_validation_status():
    """Return worker status and surface isolated initialization errors as JSON."""
    try:
        from services.historical_validation_worker import snapshot
        worker_state = snapshot()
        if not isinstance(worker_state, dict):
            raise TypeError("HISTORICAL_WORKER_STATUS_NOT_A_DICTIONARY")
    except Exception as exc:
        return {
            "status": "ERROR",
            "stage": "STATUS_INITIALIZATION",
            "last_error": f"{type(exc).__name__}: {str(exc)[:500]}",
            "result": None,
            "requested_period": None,
            "requested_months": [],
            "research_scheduler": {
                "status": "NOT_CHECKED",
                "scheduler_running": None,
                "queued_jobs": [],
                "active_heavy_research_job": None,
                "error": "Skipped because historical worker status could not be initialized.",
                "entry_authorized": False,
                "live_orders_enabled": False,
            },
            "entry_authorized": False,
            "live_orders_enabled": False,
        }

    try:
        from services.deferred_research_scheduler import queue_snapshot
        scheduler_state = queue_snapshot()
    except Exception as exc:
        scheduler_state = {
            "status": "UNAVAILABLE",
            "scheduler_running": None,
            "queued_jobs": [],
            "active_heavy_research_job": None,
            "error": f"{type(exc).__name__}: {str(exc)[:180]}",
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    return {**worker_state, "research_scheduler": scheduler_state}


@router.post("/historical-validation/run")
def start_historical_validation():
    from services.historical_validation_worker import start
    return start()


@router.get("/scan/missed-audit/status")
def missed_trade_audit_status():
    """Return the latest chronological setup audit without market-data requests."""
    from services.missed_trade_audit import snapshot
    from services.deferred_research_scheduler import queue_snapshot
    return {**snapshot(), "research_scheduler": queue_snapshot()}


@router.post("/scan/missed-audit")
def start_missed_trade_audit():
    """Queue a quota-paced replay for the verified NSE post-market window."""
    from services.missed_trade_audit import start_audit
    return start_audit()


@router.post("/scan/research")
def run_research_scan(symbols:str=Query(default=",".join(WATCHLIST.keys()),max_length=1200)):
    """Run a quality-gated, single-flight research scan and append its audit evidence."""
    scan_started_at=datetime.now(timezone.utc).isoformat()
    result=_guarded_research_scan(symbols)
    scan_completed_at=datetime.now(timezone.utc).isoformat()
    if result.get("status") in {"WAITING_FOR_MARKET_DATA", "SCAN_ALREADY_RUNNING"}:
        return {**result, "audit_persistence": {"persisted": False, "reason": result["status"]}}
    try:
        scanner_cycle_event=_persist_strategy_scan_cycle(result,scan_started_at,scan_completed_at)
        result["scanner_cycle_journaled"]=True
        result["scanner_cycle_event_id"]=scanner_cycle_event.get("event_id")
    except Exception:
        result["scanner_cycle_journaled"]=False
    persistence=_persist_research_scan_decisions(result)
    return {**result,"audit_persistence":persistence}


@router.post("/backtest/replay")
def backtest_replay(req:BacktestReplayRequest):
    total=sum(len(rows) for rows in req.candles_by_symbol.values())
    if not req.candles_by_symbol or len(req.candles_by_symbol)>25:raise HTTPException(400,"Replay requires 1–25 symbols.")
    if total>100000:raise HTTPException(413,"Replay is limited to 100,000 candles.")
    try:
        from services.backtest import simulate_trades
        return simulate_trades(req.candles_by_symbol,req.signals,starting_equity=req.starting_equity,
          risk_pct=req.risk_pct,max_slots=req.max_slots,max_daily_losses=req.max_daily_losses)
    except (ValueError,ArithmeticError) as exc:
        raise HTTPException(400,str(exc))

@router.post("/validate/outcomes")
def validate_outcomes_endpoint(req:OutcomeValidationRequest):
    try:
        from services.validation import validate_outcomes
        return validate_outcomes(req.r_multiples,bootstrap_samples=req.bootstrap_samples)
    except (ValueError,ArithmeticError) as exc:
        raise HTTPException(400,str(exc))

def _persist_strategy_scan_cycle(result: dict, started_at: str, completed_at: str) -> dict:
    """Persist per-symbol scanner coverage so later audits can reconcile trigger bars."""
    from core.journal import append_event
    outcomes = []
    for row in result.get("signals") or []:
        if isinstance(row, dict):
            outcomes.append({key: row.get(key) for key in (
                "symbol", "status", "reason", "side", "score", "trigger_bar_timestamp",
                "scan_observed_bar_timestamp", "execution_blockers", "setup_diagnostics",
                "composite_universe_score", "sector"
            )})
    return append_event("STRATEGY_SCAN_CYCLE", {
        "scan_started_at": started_at, "scan_completed_at": completed_at,
        "status": result.get("status", "UNKNOWN"),
        "universe_requested": result.get("universe_requested", 0),
        "universe_ranked": result.get("universe_ranked", 0),
        "scan_coverage": result.get("scan_coverage", {}),
        "market_regime": (result.get("market_regime") or {}).get("regime"),
        "scan_validation_status": (result.get("scan_validation") or {}).get("status", "NOT_AVAILABLE"),
        "outcomes": outcomes, "mode": "PAPER_RESEARCH_ONLY",
        "entry_authorized": False, "live_orders_enabled": False,
    })


def run_paper_strategy(symbols:str=Query(default=",".join(WATCHLIST.keys()),max_length=1200)):
    """Run a FYERS scan and automatically open governed PAPER-only entries; no per-trade owner approval."""
    from decimal import Decimal
    from core.database import connect
    from core.journal import append_event
    from services.paper_broker import open_position,positions
    from services.paper_performance import paper_performance, is_test_or_demo_trade
    from services.paper_risk_config import RISK_PER_TRADE_PCT, MAX_OPEN_POSITIONS, MINIMUM_REWARD_RISK
    from services.scanner import load_instrument_tick_sizes
    security_master = load_instrument_tick_sizes(allow_network=False)
    security_controls = security_master.get("security_controls") or {}
    scan_started_at=datetime.now(timezone.utc).isoformat()
    result=scan(symbols)
    scan_completed_at=datetime.now(timezone.utc).isoformat()
    try:
        scanner_cycle_event=_persist_strategy_scan_cycle(result,scan_started_at,scan_completed_at)
        result["scanner_cycle_journaled"]=True
        result["scanner_cycle_event_id"]=scanner_cycle_event.get("event_id")
    except Exception:
        result["scanner_cycle_journaled"]=False
    if result.get("status")!="RESEARCH_ONLY":
        return {"status":"NO_ENTRIES","reason":"SCANNER_NOT_RESEARCH_READY",
            "scan":result,"opened":[]}
    scan_rows=result.get("signals") or []
    entry_proposals=[
        row for row in scan_rows
        if isinstance(row, dict) and row.get("status") == "SIGNAL"
    ]
    # Watchlist-only and rejected research rows are not paper-entry proposals.
    # Preserve their scan-cycle evidence without misreporting them as failed
    # execution validations or passing them into paper-entry authority.
    if not entry_proposals:
        for row in scan_rows:
            if isinstance(row, dict):
                append_event("STRATEGY_SCAN_DECISION", {
                    "symbol": row.get("symbol"), "status": row.get("status"),
                    "reason": row.get("reason", "NO_SIGNAL"),
                    "source": "FYERS", "mode": "PAPER",
                })
        return {"status":"NO_ENTRIES","reason":"NO_VALID_RESEARCH_SIGNALS",
            "scan":result,"opened":[],"rejected":[]}
    validation_status=str((result.get("scan_validation") or {}).get("status","NOT_RUN")).upper()
    # A research proposal is not paper-entry authority. Automatic entries require
    # a complete scan cycle whose independent validation finished successfully.
    if validation_status != "PASS":
        return {"status":"NO_ENTRIES","reason":"SCAN_VALIDATION_NOT_PASSED",
            "scan_validation_status":validation_status,"scan":result,"opened":[],
            "rejected":[{"reason":"SCAN_VALIDATION_NOT_PASSED",
                         "validation_status":validation_status}]}
    # Scanner output is a research proposal, never an authorization. Always run
    # each proposal through the independent paper-entry authority below.
    # Market regime is an independent execution veto, not merely a scanner
    # score adjustment. Missing context is treated as unknown and blocks entry.
    market_context = result.get("market_regime")
    market_context = market_context if isinstance(market_context, dict) else {}
    regime = str(market_context.get("regime") or "UNKNOWN").strip().upper()
    if (market_context.get("entries_allowed") is not True
            or regime in {"SIDEWAYS", "HIGH_VOLATILITY", "ABNORMAL_MARKET"}):
        reason = "MARKET_REGIME_ENTRY_BLOCKED:" + regime
        return {"status":"NO_ENTRIES","reason":reason,
            "market_regime":market_context,"scan":result,"opened":[],
            "rejected":[{"reason":reason,"entries_allowed":market_context.get("entries_allowed")}]}
    opened=[];rejected=[];not_attempted=[]
    symbol_diagnostics=result.setdefault("symbol_diagnostics",{})
    def _record_paper_entry(symbol, details):
        item=symbol_diagnostics.setdefault(symbol,{"symbol":symbol,"stages":{},
            "outcome":{"status":"DIAGNOSTIC_ONLY","reason":"PAPER_ENTRY_DECISION"}})
        item["paper_entry"]=details
    account_snapshot = paper_performance()
    if not account_snapshot.get("capital_configured") or account_snapshot.get("balance") is None:
        return {"status":"NO_ENTRIES","reason":"PAPER_CAPITAL_NOT_CONFIGURED",
            "scan":result,"opened":[],"rejected":[]}
    from services.risk import daily_paper_stats
    mark_snapshot = daily_paper_stats()
    if not mark_snapshot.get("journal_available") or not mark_snapshot.get("mark_available", True):
        return {"status":"NO_ENTRIES","reason":"PAPER_ACCOUNT_EQUITY_MARK_UNAVAILABLE",
            "scan":result,"opened":[],"rejected":[]}
    equity = (
        Decimal(str(account_snapshot["balance"]))
        + Decimal(str(mark_snapshot.get("unrealized_net_pnl") or 0))
    )
    if not equity.is_finite() or equity <= 0:
        return {"status":"NO_ENTRIES","reason":"PAPER_ACCOUNT_EQUITY_INVALID",
            "scan":result,"opened":[],"rejected":[]}
    scan_signals=result.get("signals",[])
    market_context=result.get("market_regime") or {}
    for signal_index,signal in enumerate(scan_signals):
        if signal.get("status")!="SIGNAL":
            append_event("STRATEGY_SCAN_DECISION",{"symbol":signal.get("symbol"),"status":signal.get("status"),
                "reason":signal.get("reason","NO_SIGNAL"),"source":"FYERS","mode":"PAPER"})
            continue
        symbol=signal["symbol"];side=signal["side"]
        paper_stage="ONE_ENTRY_PER_DAY_CHECK"
        paper_context={"market_context":{
            "regime":market_context.get("regime"),
            "entries_allowed":market_context.get("entries_allowed"),
            "hysteresis":market_context.get("hysteresis"),
            "signal_gate":market_context.get("signal_gate"),
        }}
        with connect() as db:
            key="paper_entry:"+datetime.now(IST).date().isoformat()+":"+symbol
            prior=db.execute("SELECT value FROM app_state WHERE key=?",(key,)).fetchone()
        if prior:
            reason="ONE_ENTRY_PER_SYMBOL_PER_DAY"
            rejected.append({"symbol":symbol,"reason":reason})
            _record_paper_entry(symbol,{"status":"REJECTED","attempted":False,
                "failed_stage":paper_stage,"reason":reason,"checks":paper_context})
            continue
        # Reuse one portfolio snapshot throughout this candidate's policy
        # checks. The broker remains the atomic final authority at commit.
        current_positions=[]
        try:
            current_positions=[p for p in positions() if not is_test_or_demo_trade(p)]
            paper_stage="FRESH_QUOTE_CHECK"
            q=next((x for x in fetch_live_quotes_with_depth([symbol], include_depth=False, allow_rest_fallback=False) if x["symbol"]==symbol),None)
            paper_context["quote"]={
                "available":q is not None,"valid":bool(q and q.get("quote_valid")),
                "fresh":bool(q and q.get("quote_fresh")),"bid":(q or {}).get("bid"),
                "ask":(q or {}).get("ask"),"spread_pct":(q or {}).get("spread_pct"),
                "quality_reasons":(q or {}).get("quality_reasons",[])}
            if not q or not q.get("quote_valid") or not q.get("quote_fresh"):
                reasons=(q or {}).get("entry_rejection_reasons") or (q or {}).get("quality_reasons",[])
                raise ValueError("FRESH_SYMBOL_QUOTE_REQUIRED:"+(",".join(reasons) or "NO_VALID_QUOTE"))
            if not q.get("bid") or not q.get("ask") or Decimal(str(q["bid"])) <= 0 or Decimal(str(q["ask"])) < Decimal(str(q["bid"])):
                raise ValueError("VALID_TWO_SIDED_SYMBOL_QUOTE_REQUIRED")
            bid_value=Decimal(str(q["bid"]));ask_value=Decimal(str(q["ask"]))
            midpoint=(ask_value+bid_value)/Decimal("2")
            if midpoint<=0 or ask_value<bid_value:
                raise ValueError("VALID_TWO_SIDED_SYMBOL_QUOTE_REQUIRED")
            observed_spread=(ask_value-bid_value)/midpoint*Decimal("100")
            if not observed_spread.is_finite() or observed_spread<0:
                raise ValueError("VALID_OBSERVED_SPREAD_REQUIRED")
            # Canonical spread comes from the validated executable bid/ask pair.
            q["spread_pct"]=str(observed_spread)
            paper_context["quote"]["spread_pct"]=str(observed_spread)
            from services.entry_authority import authorize_paper_entry
            from services.portfolio_observations import current_5m_bar_observation
            paper_stage="LATEST_COMPLETED_CANDLE_CHECK"
            active_bar=current_5m_bar_observation(symbol)
            paper_context["active_5m_bar"]={k:active_bar.get(k) for k in ("bar_start","latest_completed_timestamp","source","complete")}
            if normalize_epoch_seconds(signal["trigger_bar_timestamp"])!=active_bar["bar_start"]-300:
                raise ValueError("STALE_SIGNAL_TRIGGER_BAR_NOT_LAST_COMPLETED_CANDLE")
            paper_stage="OPEN_POSITION_CHECK"
            paper_context["portfolio"]={"open_positions":sum(1 for p in current_positions if p["status"]=="OPEN"),
                "maximum_open_positions":MAX_OPEN_POSITIONS,
                "same_symbol_open":any(p["status"]=="OPEN" and p["symbol"]==symbol for p in current_positions)}
            if paper_context["portfolio"]["same_symbol_open"]:
                raise ValueError("SYMBOL_ALREADY_HAS_OPEN_POSITION")
            paper_stage="ENTRY_POLICY_AND_RISK_CHECKS"
            from services.execution_policy import evaluate_entry_policy
            policy=evaluate_entry_policy(
                signal=signal,quote=q,equity=equity,positions=current_positions,
                active_bar=active_bar,sector_map=SECTOR_MAP,
                risk_pct=RISK_PER_TRADE_PCT,minimum_reward_risk=MINIMUM_REWARD_RISK,
                max_open_positions=MAX_OPEN_POSITIONS,
                security_control=security_controls.get(symbol) or {},
            )
            order_terms=policy["order_terms"]
            entry=Decimal(order_terms["entry_price"])
            stop=Decimal(order_terms["stop_loss"])
            target=Decimal(order_terms["target_price"])
            tick_size=Decimal(order_terms["tick_size"])
            qty=policy["quantity"]
            executable_economics=policy["economics"]
            portfolio_risk=policy["risk"]
            paper_context["entry_policy"]={"order_terms":order_terms,"quantity":qty,
                "economics":executable_economics,"portfolio_risk":portfolio_risk,
                "security_control":policy.get("security_control")}
            # Final central authority runs after quote and active-bar checks,
            # MIS-margin/participation sizing, stop-risk limits and net reward/risk.
            paper_stage="CENTRAL_ENTRY_AUTHORITY"
            authority=authorize_paper_entry(quote=q,phase="PHASE_1_VALIDATION",
                instrument_valid=(symbol in WATCHLIST and q.get("fyers_symbol")==WATCHLIST.get(symbol)),
                candles_complete=True,
                expected_trigger_bar_timestamp=signal["trigger_bar_timestamp"],
                expected_signal=signal, automatic_paper_mode=True)
            paper_context["entry_authority"]={"authorized":authority.get("authorized"),
                "mode":authority.get("mode"),"failed_gates":authority.get("failed_gates",[])}
            if not authority["authorized"]:
                raise ValueError("ENTRY_AUTHORITY_BLOCKED:"+",".join(authority["failed_gates"]))
            if authority.get("mode")!="AUTOMATIC_PAPER_EXPERIMENT":
                raise ValueError("AUTOMATIC_PAPER_MODE_NOT_CONFIRMED")
            paper_stage="PAPER_POSITION_OPEN"
            position=open_position(symbol,side,qty,str(q["bid"]),str(q["ask"]),
                str(stop),str(target),strategy_managed=True,session_key=key,tick_size=str(tick_size),
                quote_snapshot=q,require_market_session=True,
                expected_trigger_bar_timestamp=signal["trigger_bar_timestamp"],
                expected_feed_generation=active_bar["feed_generation"],
                entry_metadata={"score":signal["score"],"module_scores":signal.get("module_scores",{}),
                    "indicators":signal.get("indicators",{}),"risk_checks":signal.get("risk_checks",{}),
                    "runway_r":signal.get("runway_r"),"cost_economics":executable_economics,
                    "portfolio_risk":portfolio_risk,"execution_contract":order_terms,
                    "security_control":policy.get("security_control"),
                    "market_context":{"regime":market_context.get("regime"),
                        "entries_allowed":market_context.get("entries_allowed"),
                        "hysteresis":market_context.get("hysteresis"),
                        "signal_gate":market_context.get("signal_gate")},
                    "signal_evidence":{"side":signal["side"],"setup_window":signal.get("setup_window"),
                        "indicators":signal.get("indicators"),"entry_reference":signal.get("entry_reference"),
                        "stop_loss":signal.get("stop_loss"),"tick_size":signal.get("tick_size"),
                        "target_price":signal.get("target_price"),"one_r":signal.get("one_r"),
                        "runway_constraints":signal.get("runway_constraints"),
                        "trigger_bar_timestamp":signal.get("trigger_bar_timestamp")}})
            opened.append(position)
            current_positions.append(position)
            _record_paper_entry(symbol,{"status":"OPENED","attempted":True,
                "completed_stage":paper_stage,"checks":paper_context,
                "position_id":position.get("position_id") if isinstance(position,dict) else None,
                "quantity":qty,"entry_price":str(entry),"stop_loss":str(stop),"target_price":str(target),
                "entry_liquidity_mode":position.get("entry_liquidity_mode","L1_BEST_BID_ASK"),
                "entry_spread_pct":position.get("entry_spread_pct"),
                "stop_slippage_multiplier":position.get("stop_slippage_multiplier")})
        except Exception as exc:
            reason=str(exc)
            append_event("STRATEGY_SCAN_DECISION",{"symbol":symbol,"status":"ENTRY_REJECTED",
                "reason":reason,"score":signal.get("score"),"module_scores":signal.get("module_scores",{}),
                "source":"FYERS","mode":"PAPER"})
            rejected.append({"symbol":symbol,"reason":reason})
            _record_paper_entry(symbol,{"status":"REJECTED","attempted":True,
                "failed_stage":paper_stage,"reason":reason,"checks":paper_context})
        if sum(1 for p in current_positions if p['status']=='OPEN')>=MAX_OPEN_POSITIONS:
            for pending in scan_signals[signal_index+1:]:
                if pending.get("status")=="SIGNAL":
                    pending_symbol=pending.get("symbol")
                    reason="MAX_OPEN_POSITIONS_REACHED_BEFORE_PAPER_ENTRY_CHECK"
                    not_attempted.append({"symbol":pending_symbol,"reason":reason})
                    _record_paper_entry(pending_symbol,{"status":"NOT_ATTEMPTED","attempted":False,
                        "failed_stage":"PORTFOLIO_CAPACITY","reason":reason,
                        "checks":{"maximum_open_positions":MAX_OPEN_POSITIONS}})
            break
    return {"status":"PAPER_RUN_COMPLETE","scan":result,"opened":opened,"rejected":rejected,
        "not_attempted":not_attempted,
        "open_positions":sum(1 for p in positions() if p["status"]=="OPEN"),
        "live_orders_enabled":False,"data_access":"FYERS_READ_ONLY",
        "note":"Automatic paper execution after objective gates. Simulated MIS sizing is capped at 4x with margin reserved; actual FYERS instrument eligibility and broker margin remain unverified. No broker order routing."}


@router.post("/paper-run")
def paper_run_endpoint(symbols: str = Query(default=",".join(WATCHLIST.keys()), max_length=1200)):
    """Run automatic PAPER entries through the same readiness and single-flight gate."""
    from services.research_scanner_worker import (
        _check_market_data_readiness, acquire_scan_slot, release_scan_slot,
        begin_scan_progress,
    )
    readiness = _check_market_data_readiness()
    if readiness.get("status") != "READY":
        return {
            "status": "WAITING_FOR_MARKET_DATA",
            "reason": readiness.get("reason", "Required live market data is not ready."),
            "data_readiness": readiness,
            "opened": [],
            "rejected": [],
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    if not acquire_scan_slot():
        return {
            "status": "SCAN_ALREADY_RUNNING",
            "reason": "Another manual or automatic scan is already running; this request was not queued.",
            "opened": [],
            "rejected": [],
            "entry_authorized": False,
            "live_orders_enabled": False,
        }
    begin_scan_progress("STARTING", "Readiness checks passed; initializing guarded paper run.")
    try:
        result = run_paper_strategy(symbols)
        result["data_readiness"] = readiness
        return result
    finally:
        release_scan_slot()


@router.post("/portfolio/stress")
def portfolio_stress_endpoint(req:PortfolioStressRequest):
    try:
        from services.portfolio_stress import historical_portfolio_stress
        return historical_portfolio_stress(req.returns_by_symbol,req.weights)
    except (ValueError,ArithmeticError) as exc:
        raise HTTPException(400,str(exc))


@router.post("/validate/walk-forward")
def walk_forward_endpoint(req:WalkForwardRequest):
    try:
        from services.walk_forward import chronological_validation
        return chronological_validation(req.trades,folds=req.folds,
          holdout_fraction=req.holdout_fraction,embargo_trades=req.embargo_trades)
    except (ValueError,ArithmeticError,KeyError) as exc:
        raise HTTPException(400,str(exc))
