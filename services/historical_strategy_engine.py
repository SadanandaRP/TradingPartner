"""Historical-only evaluator; shared live strategy code remains unchanged."""
from __future__ import annotations
from decimal import ROUND_FLOOR, ROUND_CEILING
from services.strategy_engine import *
from services.strategy_engine import _setup_input_diagnostics

def stop_and_runway_diagnostic(side,entry,pullback,atr14,tick,obstacles,adr_abs,session_range_consumed,spread_pct=None,*,session_consumed_override=None,adr_boundary_override=None):
    """Calculate a structural stop and diagnostic runway without a historical 2R entry gate."""
    e,a=dec(entry),dec(atr14);ts=dec(tick)
    if a<=0 or ts<=0:return None,"STOP_DISTANCE_INPUT_INVALID"
    if side not in {"LONG","SHORT"}:return None,"INVALID_SETUP_DIRECTION"
    consumed=dec(session_range_consumed if session_consumed_override is None else session_consumed_override)
    spread=D(0) if spread_pct is None else dec(spread_pct)
    adr=dec(adr_abs)
    if consumed<0 or spread<0 or adr<=0:return None,"RUNWAY_CONSUMPTION_OR_SPREAD_INVALID"
    raw=dec(pullback["low"])-D("0.5")*a if side=="LONG" else dec(pullback["high"])+D("0.5")*a
    mode=ROUND_FLOOR if side=="LONG" else ROUND_CEILING
    sl=(raw/ts).to_integral_value(rounding=mode)*ts
    if (side=="LONG" and sl>=e) or (side=="SHORT" and sl<=e) or sl<=0:
        return None,"STOP_NOT_BEYOND_SETUP_INVALIDATION"
    from services.paper_risk_config import MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT
    minimum_distance=max(a,e*MINIMUM_STOP_DISTANCE_PCT/D(100))
    maximum_distance=e*MAX_STOP_DISTANCE_PCT/D(100)
    if minimum_distance>maximum_distance:
        return None,"STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM"
    if abs(e-sl)<minimum_distance:
        min_stop=e-minimum_distance if side=="LONG" else e+minimum_distance
        sl=(min_stop/ts).to_integral_value(rounding=ROUND_FLOOR if side=="LONG" else ROUND_CEILING)*ts
    one_r=abs(e-sl)
    if one_r<=0:return None,"STOP_DISTANCE_INPUT_INVALID"
    if one_r>maximum_distance:
        return None,"STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM"
    levels=[dec(x) for x in obstacles]
    # The ADR boundary override is the historical-only path: historical
    # bid/ask and spread are unavailable, so enforce exactly one tick even
    # if a caller accidentally supplies spread_pct.
    obstacle_buffer=(
        ts if adr_boundary_override is not None
        else max(ts,e*spread/D(100))
    )
    forward=[max(D(0),x-e-obstacle_buffer) for x in levels if x>e] if side=="LONG" else [max(D(0),e-x-obstacle_buffer) for x in levels if x<e]
    adr_capacity=D("0.85")*adr
    adr_budget_exhausted=consumed>=adr_capacity
    if adr_boundary_override is not None:
        if adr_budget_exhausted:
            adr_runway=D(0)
        else:
            boundary=dec(adr_boundary_override)
            raw_adr_runway=(
                max(D(0),boundary-e) if side=="LONG"
                else max(D(0),e-boundary)
            )
            # Historical ADR-boundary runway uses the enforced one-tick
            # buffer, matching the obstacle calculation above.
            adr_runway=max(D(0),raw_adr_runway-obstacle_buffer)
    else:
        # The remaining ADR budget is also an executable runway constraint;
        # reserve the same spread/tick buffer used for structural obstacles.
        adr_runway=max(D(0),adr_capacity-consumed-obstacle_buffer)
    runway=min(min(forward),adr_runway) if forward else adr_runway
    # Runway is diagnostic only in historical research; it never rejects an entry.
    # The fixed 2R price is an exit-model reference, not a runway eligibility gate.
    target_raw=e+(D("2.0")*one_r if side=="LONG" else -D("2.0")*one_r)
    target=round_target_to_tick(target_raw,ts,side)
    return {"stop":sl,"one_r":one_r,"runway":runway,"r_available":runway/one_r,
            "target":target,"adr_capacity":adr_capacity,"adr_runway":adr_runway,
            "adr_budget_exhausted":adr_budget_exhausted,
            "obstacle_buffer":obstacle_buffer,
            "nearest_buffered_obstacle_distance":min(forward) if forward else None},None



def evaluate_setup(symbol,candles_5m,candles_15m,*,tick_size,obstacles,adr_abs,day_range,
                   day_open=None,relative_strength=50,liquidity=50,spread_pct=None,minimum_score=75,
                   session_candles=None,time_of_day_rvol=None,indicator_snapshot=None,feed_generation=None,
                   require_indicator_snapshot=False,obstacle_evidence=None,
                   runway_session_consumed_by_side=None,
                   runway_adr_boundary_by_side=None):
    if len(candles_5m)<40 or len(candles_15m)<30:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_candles,
            failed_stage="HISTORICAL_INPUT",
            reason="INSUFFICIENT_HISTORICAL_BARS", minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INSUFFICIENT_HISTORICAL_BARS",
                "setup_diagnostics":diagnostic}
    closes=[dec(c["close"]) for c in candles_5m]
    i=len(candles_5m)-1
    snapshot_matches = bool(
        isinstance(indicator_snapshot, dict)
        and indicator_snapshot.get("status") == "READY"
        # A timestamp match is insufficient after a same-timestamp correction.
        # Only consume a rolling snapshot after the builder generation is processed.
        and indicator_snapshot.get("rolling_sync_status") == "SYNCED"
        and indicator_snapshot.get("indicator_source") == "CANDLE_STORE_COMPLETED_CANDLES"
        and int(indicator_snapshot.get("indicator_source_generation") or 0)
            == int(indicator_snapshot.get("generation") or -1)
        and int((indicator_snapshot.get("indicator_source_timestamps") or {}).get("5m") or 0)
            == normalize_epoch_seconds(candles_5m[-1]["timestamp"])
        and int((indicator_snapshot.get("indicator_source_timestamps") or {}).get("15m") or 0)
            == normalize_epoch_seconds(candles_15m[-1]["timestamp"])
        and int(indicator_snapshot.get("latest_5m_timestamp") or 0)
            == normalize_epoch_seconds(candles_5m[-1]["timestamp"])
        and int(indicator_snapshot.get("latest_15m_timestamp") or 0)
            == normalize_epoch_seconds(candles_15m[-1]["timestamp"])
        and (
            feed_generation is None
            or int(indicator_snapshot.get("feed_generation") or 0) == int(feed_generation)
        )
    )
    if require_indicator_snapshot and not snapshot_matches:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_candles,
            failed_stage="INDICATOR_SNAPSHOT",
            reason="ROLLING_INDICATOR_SNAPSHOT_NOT_SYNCED",
            minimum_score=minimum_score,
        )
        return {"symbol": symbol, "status": "REJECTED",
                "reason": "ROLLING_INDICATOR_SNAPSHOT_NOT_SYNCED",
                "setup_diagnostics": diagnostic}
    if snapshot_matches:
        e20_value=dec(indicator_snapshot["ema20"]) if indicator_snapshot.get("ema20") is not None else None
        a14_value=dec(indicator_snapshot["atr14"]) if indicator_snapshot.get("atr14") is not None else None
        vw_value=dec(indicator_snapshot["vwap"]) if indicator_snapshot.get("vwap") is not None else None
        rv_value=dec(indicator_snapshot["relative_volume20"]) if indicator_snapshot.get("relative_volume20") is not None else None
        adx_value=dec(indicator_snapshot["adx14"]) if indicator_snapshot.get("adx14") is not None else None
    else:
        e20=ema(closes,20);a14=atr(candles_5m,14);vw=vwap(candles_5m);rv=relative_volume(candles_5m,20)
        adx15=adx(candles_15m,14)
        e20_value=e20[i];a14_value=a14[i];vw_value=vw[i];rv_value=rv[i]
        adx_value=adx15[-1] if adx15 else None
    indicator_values = {
        "ema20_5m": str(e20_value) if e20_value is not None else None,
        "atr14_5m": str(a14_value) if a14_value is not None else None,
        "vwap_5m": str(vw_value) if vw_value is not None else None,
        "relative_volume20_5m": str(rv_value) if rv_value is not None else None,
        "adx14_15m": str(adx_value) if adx_value is not None else None,
        "time_of_day_rvol": str(time_of_day_rvol) if time_of_day_rvol is not None else None,
    }
    session_rows=list(session_candles) if session_candles is not None else list(candles_5m)
    # EMA20 and per-bar RVOL are readiness prerequisites, not directional
    # entry filters. Every scanner candidate must have all five published values.
    if None in (e20_value,a14_value,vw_value,rv_value,adx_value):
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="INDICATOR_VALIDATION", reason="INDICATOR_WARMUP",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INDICATOR_WARMUP",
                "setup_diagnostics":diagnostic}
    if adx_value<D(18):
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="TREND_STRENGTH", reason="ADX_BELOW_18",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"ADX_BELOW_18",
                "setup_diagnostics":diagnostic}
    tod_rvol=dec(time_of_day_rvol) if time_of_day_rvol is not None else rv_value
    indicator_values["time_of_day_rvol"] = str(tod_rvol) if tod_rvol is not None else None
    if tod_rvol is None or tod_rvol<=0:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="RELATIVE_VOLUME", reason="TIME_OF_DAY_RVOL_UNAVAILABLE",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"TIME_OF_DAY_RVOL_UNAVAILABLE",
                "setup_diagnostics":diagnostic}
    if not session_rows:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="NO_CURRENT_SESSION_CANDLES",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"NO_CURRENT_SESSION_CANDLES",
                "setup_diagnostics":diagnostic}
    try:
        session_dates={epoch_ist_date(x["timestamp"]) for x in session_rows}
        stamps=[normalize_epoch_seconds(x["timestamp"]) for x in session_rows]
    except (KeyError,ValueError,TypeError,OverflowError):
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="INVALID_SESSION_CANDLE_TIMESTAMP",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"INVALID_SESSION_CANDLE_TIMESTAMP",
                "setup_diagnostics":diagnostic}
    if len(session_dates)!=1:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="CROSS_SESSION_SETUP_WINDOW",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"CROSS_SESSION_SETUP_WINDOW",
                "setup_diagnostics":diagnostic}
    if stamps!=sorted(stamps) or len(set(stamps))!=len(stamps):
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_CANDLES", reason="OUT_OF_ORDER_OR_DUPLICATE_SESSION_CANDLES",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"REJECTED","reason":"OUT_OF_ORDER_OR_DUPLICATE_SESSION_CANDLES",
                "setup_diagnostics":diagnostic}
    if len(session_rows)<5:
        diagnostic = _setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            failed_stage="SAME_SESSION_SETUP", reason="INSUFFICIENT_SAME_SESSION_SETUP_BARS",
            minimum_score=minimum_score,
        )
        return {"symbol":symbol,"status":"NO_SIGNAL","reason":"INSUFFICIENT_SAME_SESSION_SETUP_BARS",
                "setup_diagnostics":diagnostic}
    c=session_rows[-1];prev=session_rows[-2]
    diagnostics = {
        **_setup_input_diagnostics(
            candles_5m, candles_15m, session_rows, indicators=indicator_values,
            minimum_score=minimum_score,
        ),
        "failed_stage": None,
        "failure_reason": None,
        "windows_tested": 0, "directional_impulses": 0,
        "pullbacks_in_range": 0, "directional_trigger_bars": 0,
        "valid_triggers": 0, "score_passes": 0, "runway_passes": 0,
        "stop_distance_failures": 0, "runway_failures": 0,
        "level_validation_failures": 0,
        "latest_5m_timestamp": c.get("timestamp"),
        "latest_5m_candle": {k:c.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "previous_5m_candle": {k:prev.get(k) for k in ("timestamp","open","high","low","close","volume")},
        "session_bars": len(session_rows), "window_records": [],
    }
    results=[]
    for impulse_len,pull_len,impulse,pull in disjoint_impulse_pullback_windows(session_rows):
        diagnostics["windows_tested"] += 1
        imp_high=max(dec(x["high"]) for x in impulse)
        imp_low=min(dec(x["low"]) for x in impulse)
        imp_open=dec(impulse[0]["open"])
        imp_close=dec(impulse[-1]["close"])
        bullish=imp_close>imp_open
        bearish=imp_close<imp_open
        sides=[]
        window_record={"impulse_bars":impulse_len,"pullback_bars":pull_len,
            "impulse_direction":"LONG" if bullish else ("SHORT" if bearish else "NON_DIRECTIONAL"),
            "impulse_open":str(imp_open),"impulse_close":str(imp_close),
            "impulse_high":str(imp_high),"impulse_low":str(imp_low),
            "impulse_candles":[{k:x.get(k) for k in ("timestamp","open","high","low","close","volume")} for x in impulse],
            "pullback_candles":[{k:x.get(k) for k in ("timestamp","open","high","low","close","volume")} for x in pull],
            "trigger_candle_timestamp":c.get("timestamp"),
            "trigger_candle":{k:c.get(k) for k in ("timestamp","open","high","low","close","volume")},"attempts":[]}
        window_stamps=[normalize_epoch_seconds(x["timestamp"]) for x in impulse+pull+[c]]
        if any(b-a!=300 for a,b in zip(window_stamps,window_stamps[1:])):
            window_record["rejection_stage"]="SETUP_WINDOW"
            window_record["rejection_reason"]="GAP_IN_SETUP_WINDOW"
            diagnostics["window_records"].append(window_record)
            continue
        if not bullish and not bearish:
            window_record["rejection_stage"]="IMPULSE"
            window_record["rejection_reason"]="IMPULSE_NOT_DIRECTIONAL"
            diagnostics["window_records"].append(window_record)
            continue
        diagnostics["directional_impulses"] += 1
        if bullish:
            retrace=pullback_retracement("LONG",imp_high,imp_low,pull)
            in_band=retrace is not None and D(".25")<=retrace<=D(".60")
            long_attempt={"side":"LONG","retracement":str(retrace) if retrace is not None else None,"pullback_in_25_60_band":in_band}
            window_record["attempts"].append(long_attempt)
            if not in_band:
                long_attempt["rejection_stage"]="PULLBACK_RETRACEMENT"
                long_attempt["rejection_reason"]="PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"
            if in_band:
                diagnostics["pullbacks_in_range"] += 1
                long_attempt["trigger_candle_direction_match"]=dec(c["close"])>dec(c["open"])
                if long_attempt["trigger_candle_direction_match"]:
                    diagnostics["directional_trigger_bars"] += 1
                    sides.append(("LONG",retrace,long_attempt))
                else:
                    long_attempt["rejection_stage"]="DIRECTION_CONFIRMATION"
                    long_attempt["rejection_reason"]="LATEST_CANDLE_NOT_BULLISH"
        if bearish:
            retrace=pullback_retracement("SHORT",imp_high,imp_low,pull)
            in_band=retrace is not None and D(".25")<=retrace<=D(".60")
            short_attempt={"side":"SHORT","retracement":str(retrace) if retrace is not None else None,"pullback_in_25_60_band":in_band}
            window_record["attempts"].append(short_attempt)
            if not in_band:
                short_attempt["rejection_stage"]="PULLBACK_RETRACEMENT"
                short_attempt["rejection_reason"]="PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"
            if in_band:
                diagnostics["pullbacks_in_range"] += 1
                short_attempt["trigger_candle_direction_match"]=dec(c["close"])<dec(c["open"])
                if short_attempt["trigger_candle_direction_match"]:
                    diagnostics["directional_trigger_bars"] += 1
                    sides.append(("SHORT",retrace,short_attempt))
                else:
                    short_attempt["rejection_stage"]="DIRECTION_CONFIRMATION"
                    short_attempt["rejection_reason"]="LATEST_CANDLE_NOT_BEARISH"
        for side,retrace,attempt in sides:
            trigger_eval=trigger_diagnostic(side,c,prev,a14_value,vw_value)
            attempt["trigger_evaluation"]=trigger_eval
            if not trigger_eval["passed"]:
                attempt["rejection_stage"]="TRIGGER_CONFIRMATION"
                attempt["rejection_reason"]=",".join(trigger_eval["failed_checks"])
                continue
            attempt["trigger_valid"]=True
            diagnostics["valid_triggers"] += 1
            adx_score=adx_momentum_score(adx_value)
            # Relative strength is directional: reward outperformance for longs
            # and underperformance versus NIFTY for shorts on the same 0..100 scale.
            dual_rs_score=directional_relative_strength_score(relative_strength,side)
            rvol_score=min(D(100),tod_rvol/D("1.3")*100)
            pull_score=max(D(0),100-abs(retrace-D(".425"))*400)
            candle_score=candle_conviction_spread_score(side,c,spread_pct)
            score=score_signal({"adx_momentum":adx_score,
                "dual_relative_strength":dual_rs_score,"time_of_day_rvol":rvol_score,
                "golden_retracement":pull_score,"candle_conviction_spread":candle_score})
            attempt["score"]=str(score); attempt["minimum_score"]=str(dec(minimum_score))
            attempt["module_scores"]={"adx_momentum":str(adx_score),"dual_relative_strength":str(dual_rs_score),"time_of_day_rvol":str(rvol_score),"golden_retracement":str(pull_score),"candle_conviction_spread":str(candle_score)}
            if score<D(minimum_score):
                attempt["rejection_stage"]="SCORE"; attempt["rejection_reason"]="TRIGGER_SCORE_BELOW_MINIMUM"; continue
            diagnostics["score_passes"] += 1
            pb={"low":min(dec(x["low"]) for x in pull),
                "high":max(dec(x["high"]) for x in pull)}
            entry=dec(c["close"])
            travelled=directional_session_travel(side,entry,day_open) if day_open is not None else D(0)
            session_rows=list(session_candles or [])
            session_high=max((dec(x["high"]) for x in session_rows),default=entry)
            session_low=min((dec(x["low"]) for x in session_rows),default=entry)
            session_range_consumed=session_high-session_low
            session_consumed_override = None
            if isinstance(runway_session_consumed_by_side, dict):
                session_consumed_override = runway_session_consumed_by_side.get(side)
            adr_boundary_override = (
                runway_adr_boundary_by_side.get(side)
                if isinstance(runway_adr_boundary_by_side, dict) else None
            )
            consumed = dec(
                session_consumed_override
                if session_consumed_override is not None else session_range_consumed
            )
            levels,level_failure=stop_and_runway_diagnostic(
                side,entry,pb,a14_value,tick_size,obstacles,adr_abs,
                session_range_consumed,spread_pct,
                session_consumed_override=session_consumed_override,
                adr_boundary_override=adr_boundary_override)
            adr_capacity_for_attempt = D("0.85") * dec(adr_abs)
            adr_budget_exhausted = consumed >= adr_capacity_for_attempt
            # Keep diagnostic ADR runway arithmetic identical to the helper:
            # historical boundary overrides use one tick; ordinary mode uses
            # the greater of one tick and the observed spread buffer.
            adr_execution_buffer = (
                dec(tick_size) if adr_boundary_override is not None
                else max(
                    dec(tick_size),
                    entry * (D(0) if spread_pct is None else dec(spread_pct)) / D(100),
                )
            )
            if adr_boundary_override is not None:
                raw_boundary_runway = (
                    max(D(0), dec(adr_boundary_override) - entry)
                    if side == "LONG" else
                    max(D(0), entry - dec(adr_boundary_override))
                )
                adr_runway_before_obstacles = (
                    D(0) if adr_budget_exhausted else
                    max(D(0), raw_boundary_runway - adr_execution_buffer)
                )
            else:
                adr_runway_before_obstacles = max(
                    D(0), adr_capacity_for_attempt - consumed - adr_execution_buffer
                )
            if levels is not None and adr_runway_before_obstacles != levels["adr_runway"]:
                raise ArithmeticError("ADR_RUNWAY_DIAGNOSTIC_DOES_NOT_MATCH_HELPER")
            attempt["risk_inputs"]={"entry":str(entry),"pullback_low":str(pb["low"]),"pullback_high":str(pb["high"]),"atr14":str(a14_value),
                "stop_distance_policy":"STRUCTURAL_STOP_ATR_FLOOR_0_45_PERCENT_MINIMUM_1_50_PERCENT_MAXIMUM",
                "day_range":str(day_range),"day_open":str(day_open) if day_open is not None else None,
                "directional_travel_to_entry":str(travelled),
                "session_range_consumed_full":str(session_range_consumed),
                "adr_consumed_range":str(consumed),
                "adr_consumption_basis":"ENTRY_TO_DIRECTIONAL_ADR_BOUNDARY" if adr_boundary_override is not None else ("DIRECTIONAL_SESSION_EXTREME_FROM_OPEN" if session_consumed_override is not None else "FULL_SESSION_HIGH_LOW_RANGE"),
                "adr_capacity":str(adr_capacity_for_attempt),
                "adr_budget_exhausted":adr_budget_exhausted,
                "adr_boundary_price":str(adr_boundary_override) if adr_boundary_override is not None else None,
                "adr_runway_before_obstacles":str(adr_runway_before_obstacles),
                "adr_execution_buffer":str(adr_execution_buffer),
                "adr_abs":str(adr_abs),"obstacles":[str(x) for x in obstacles]}
            if not levels:
                attempt["rejection_stage"]="STOP_RUNWAY"; attempt["rejection_reason"]=level_failure
                if level_failure and level_failure.startswith("STOP_DISTANCE_"):
                    diagnostics["stop_distance_failures"] += 1
                elif level_failure in {"MINIMUM_2R_RUNWAY_NOT_AVAILABLE","RUNWAY_OBSTACLE_UNAVAILABLE"}:
                    diagnostics["runway_failures"] += 1
                else:
                    diagnostics["level_validation_failures"] += 1
                continue
            diagnostics["runway_passes"] += 1
            attempt["risk_result"]={"stop":str(levels["stop"]),"one_r":str(levels["one_r"]),"runway":str(levels["runway"]),"available_r":str(levels["r_available"]),"target":str(levels["target"])}
            attempt["decision"]="SIGNAL"
            module_scores={"adx_momentum":str(adx_score),
                "dual_relative_strength":str(dual_rs_score),"time_of_day_rvol":str(rvol_score),
                "golden_retracement":str(pull_score),"candle_conviction_spread":str(candle_score)}
            results.append({"symbol":symbol,"side":side,"status":"SIGNAL","score":str(score),
                # Execution contract needs the same tick size used by strategy level construction.
                "tick_size":str(dec(tick_size)),
                "time_of_day_rvol":str(tod_rvol),"trigger_bar_volume":str(dec(c.get("volume",0))),
                "trigger_bar_timestamp":c.get("timestamp"),"module_scores":module_scores,
                "setup_window":{"impulse_bars":impulse_len,"pullback_bars":pull_len},
                "context_scores":{"liquidity":str(dec(liquidity))},
                "entry_reference":str(entry),"stop_loss":str(levels["stop"]),
                "target_price":str(levels["target"]),
                "one_r":str(levels["one_r"]),"runway_r":str(levels["r_available"]),
                "indicators":{"ema20":str(e20_value),"atr14":str(a14_value),"vwap":str(vw_value),
                    "rvol":str(tod_rvol),"rvol_per_bar":str(rv_value),
                    "adx15":str(adx_value)},
                "risk_checks":{"minimum_score":str(dec(minimum_score)),
                    "minimum_runway_r":None,"runway_policy":"DIAGNOSTIC_ONLY_NO_ENTRY_REJECTION","trigger_valid":True},
                "runway_constraints":{
                    "pullback_low":str(pb["low"]),"pullback_high":str(pb["high"]),
                    "atr14":str(a14_value),"adr_abs":str(dec(adr_abs)),
                    "day_open":str(dec(day_open)) if day_open is not None else None,
                    "session_high":str(session_high),"session_low":str(session_low),
                    "session_range_consumed":str(session_range_consumed),
                    "adr_consumed_range":str(session_range_consumed if session_consumed_override is None else dec(session_consumed_override)),
                    "adr_boundary_price":str(adr_boundary_override) if adr_boundary_override is not None else None,
                    "adr_runway_from_entry":str(levels["adr_runway"]),
                    "adr_execution_buffer":str(levels["obstacle_buffer"]),
                    "adr_budget_exhausted":levels["adr_budget_exhausted"],
                    "adr_consumption_basis":"ENTRY_TO_DIRECTIONAL_ADR_BOUNDARY" if adr_boundary_override is not None else ("FULL_SESSION_HIGH_LOW_RANGE" if session_consumed_override is None else "DIRECTIONAL_SESSION_EXTREME_FROM_OPEN"),
                    "spread_pct":str(dec(spread_pct)) if spread_pct is not None else None,
                    "obstacles":[str(x) for x in obstacles],
                    "intraday_obstacle_evidence":list(obstacle_evidence or []),
                    "travel_basis":"DIRECTIONAL_FROM_SESSION_OPEN_DIAGNOSTIC_ONLY",
                    "adr_basis":"14_COMPLETED_SESSION_AVERAGE_HIGH_LOW_RANGE_AS_TOTAL_SESSION_RANGE_BUDGET",
                    "obstacle_buffer_basis":"MAX_ONE_TICK_OR_OBSERVED_FULL_SPREAD",
                }})
        diagnostics["window_records"].append(window_record)
    results.sort(key=lambda x:(-D(x["score"]),-D(x["runway_r"]),
        x["setup_window"]["pullback_bars"],x["setup_window"]["impulse_bars"]))

    if results:
        results[0]["setup_diagnostics"] = diagnostics
        return results[0]
    return {"symbol":symbol,"status":"NO_SIGNAL","reason":setup_no_signal_reason(diagnostics),
        "setup_diagnostics":diagnostics}
