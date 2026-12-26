"""Independent integrity and indicator checks for scanner research inputs.

These checks do not generate signals or authorize entries. Any failed check
is a hard research rejection; final paper-entry gates remain independent.
"""
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
from core.time_utils import normalize_epoch_seconds, epoch_ist_date

D = Decimal


def _number(value, field):
    if isinstance(value, bool):
        raise ValueError(f"{field}_NOT_NUMERIC")
    try:
        result = D(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"{field}_NOT_NUMERIC")
    if not result.is_finite():
        raise ValueError(f"{field}_NOT_FINITE")
    return result


def _independent_intraday_structure_evidence(candles_5m, candles_15m):
    """Rebuild the scanner's confirmed 5m/15m pivot evidence independently."""
    evidence = []
    for timeframe, source_rows, interval, lookback in (
        ("5m", candles_5m, 300, 78),
        ("15m", candles_15m or [], 900, 32),
    ):
        rows = list(source_rows or [])[-lookback:]
        if len(rows) < 5:
            continue
        stamps = [normalize_epoch_seconds(row["timestamp"]) for row in rows]
        if (any(stamp % interval for stamp in stamps)
                or any(right <= left for left, right in zip(stamps, stamps[1:]))):
            raise ValueError("INDEPENDENT_INTRADAY_STRUCTURE_CANDLE_ALIGNMENT_FAILED")
        highs = [_number(row["high"], "STRUCTURE_HIGH") for row in rows]
        lows = [_number(row["low"], "STRUCTURE_LOW") for row in rows]
        for index in range(2, len(rows) - 2):
            left_highs, right_highs = highs[index - 2:index], highs[index + 1:index + 3]
            left_lows, right_lows = lows[index - 2:index], lows[index + 1:index + 3]
            if (all(highs[index] > value for value in left_highs)
                    and all(highs[index] >= value for value in right_highs)):
                evidence.append((timeframe, "CONFIRMED_SWING_HIGH",
                                 stamps[index], highs[index]))
            if (all(lows[index] < value for value in left_lows)
                    and all(lows[index] <= value for value in right_lows)):
                evidence.append((timeframe, "CONFIRMED_SWING_LOW",
                                 stamps[index], lows[index]))
        # Independently reconstruct provisional extremes from the five
        # completed bars preceding the latest trigger bar. The latest bar is
        # excluded to avoid treating its own wick as an obstacle to its close.
        provisional_end = len(rows) - 1
        provisional_start = max(0, provisional_end - 5)
        # With at least five rows, the preceding-bar window is guaranteed
        # non-empty; avoid an unreachable conditional branch here.
        window = range(provisional_start, provisional_end)
        high_index = max(window, key=lambda item: highs[item])
        low_index = min(window, key=lambda item: lows[item])
        evidence.append((timeframe, "PROVISIONAL_RECENT_HIGH",
                         stamps[high_index], highs[high_index]))
        evidence.append((timeframe, "PROVISIONAL_RECENT_LOW",
                         stamps[low_index], lows[low_index]))
    return set(evidence)


def evaluate_two_r_outcome(signal, future_candles, *, costs_per_share=0):
    """Offline +2R-before-initial-stop measurement; same-bar touches stay ambiguous."""
    side=str(signal.get("side","")).upper()
    if side not in {"LONG","SHORT"}:raise ValueError("INVALID_SIGNAL_SIDE")
    entry=_number(signal.get("entry_price",signal.get("entry_reference")),"ENTRY")
    stop=_number(signal.get("stop_loss"),"STOP")
    one_r=abs(entry-stop);costs=_number(costs_per_share,"COSTS_PER_SHARE")
    if one_r<=0 or costs<0:raise ValueError("INVALID_OUTCOME_RISK_OR_COSTS")
    if (side=="LONG" and stop>=entry) or (side=="SHORT" and stop<=entry):
        raise ValueError("INITIAL_STOP_ON_WRONG_SIDE")
    signal_stamp=signal.get("trigger_bar_timestamp",signal.get("signal_timestamp"))
    target=entry+(D(2)*one_r+costs if side=="LONG" else -(D(2)*one_r+costs))
    mfe=mae=D(0);outcome="NO_TOUCH";event_timestamp=None;bars_to_event=None
    eligible=[]
    for candle in sorted(future_candles or [],key=lambda row:normalize_epoch_seconds(row["timestamp"])):
        stamp=normalize_epoch_seconds(candle["timestamp"])
        if signal_stamp is None or stamp>normalize_epoch_seconds(signal_stamp):
            eligible.append((stamp,candle))
    for index,(stamp,candle) in enumerate(eligible,start=1):
        high=_number(candle["high"],"FUTURE_HIGH");low=_number(candle["low"],"FUTURE_LOW")
        if high<low:raise ValueError("INVALID_FUTURE_CANDLE_RANGE")
        if side=="LONG":
            mfe=max(mfe,high-entry-costs);mae=max(mae,entry-low+costs)
            target_hit,stop_hit=high>=target,low<=stop
        else:
            mfe=max(mfe,entry-low-costs);mae=max(mae,high-entry+costs)
            target_hit,stop_hit=low<=target,high>=stop
        if target_hit or stop_hit:
            outcome="AMBIGUOUS_SAME_BAR" if target_hit and stop_hit else ("TWO_R_FIRST" if target_hit else "STOP_FIRST")
            event_timestamp=stamp;bars_to_event=index;break
    return {"symbol":signal.get("symbol"),"side":side,"outcome":outcome,
            "entry_price":str(entry),"initial_stop":str(stop),"two_r_price":str(target),
            "costs_per_share":str(costs),"mfe_r_net":str(mfe/one_r),
            "mae_r_cost_inclusive":str(mae/one_r),"event_timestamp":event_timestamp,
            "bars_to_event":bars_to_event,"entry_time_bucket":signal.get("entry_time_bucket"),
            "market_regime":signal.get("market_regime")}


def summarize_two_r_outcomes(outcomes):
    """Summarize +2R-first outcomes separately from ambiguous and untouched samples."""
    rows=list(outcomes or [])
    def basic(group):
        counts={key:sum(x.get("outcome")==key for x in group)
                for key in ("TWO_R_FIRST","STOP_FIRST","AMBIGUOUS_SAME_BAR","NO_TOUCH")}
        resolved=counts["TWO_R_FIRST"]+counts["STOP_FIRST"]
        return {"sample_size":len(group),**counts,"resolved_sample_size":resolved,
                "two_r_first_rate":counts["TWO_R_FIRST"]/resolved if resolved else None,
                "mean_mfe_r_net":sum(_number(x["mfe_r_net"],"MFE_R") for x in group)/len(group) if group else None,
                "mean_mae_r_cost_inclusive":sum(_number(x["mae_r_cost_inclusive"],"MAE_R") for x in group)/len(group) if group else None}
    result=basic(rows)
    for field in ("symbol","entry_time_bucket","market_regime"):
        groups={}
        for row in rows:groups.setdefault(row.get(field) or "UNKNOWN",[]).append(row)
        result[field+"_breakdown"]={key:basic(group) for key,group in groups.items()}
    return result


def validate_candles(candles, *, interval_seconds=None, require_contiguous=False):
    """Validate candle schema, OHLCV relationships and timestamp ordering."""
    errors = []
    samples = []
    previous = None
    session = None
    checked = 0
    for index, candle in enumerate(candles or []):
        try:
            stamp = normalize_epoch_seconds(candle["timestamp"])
            values = {key: _number(candle[key], key.upper())
                      for key in ("open", "high", "low", "close", "volume")}
            o, h, low, close, volume = (values[k] for k in ("open", "high", "low", "close", "volume"))
            if min(o, h, low, close) <= 0:
                raise ValueError("NON_POSITIVE_OHLC")
            if volume < 0:
                raise ValueError("NEGATIVE_VOLUME")
            if h < max(o, low, close) or low > min(o, h, close):
                raise ValueError("INCONSISTENT_OHLC")
            if previous is not None:
                if stamp <= previous:
                    raise ValueError("DUPLICATE_OR_OUT_OF_ORDER_TIMESTAMP")
                if require_contiguous and interval_seconds and stamp - previous != interval_seconds:
                    raise ValueError("MISSING_OR_IRREGULAR_INTERVAL")
                if require_contiguous and session != epoch_ist_date(stamp):
                    raise ValueError("CROSS_SESSION_SERIES")
            previous = stamp
            session = epoch_ist_date(stamp)
            checked += 1
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            reason = str(exc) or "INVALID_CANDLE"
            errors.append({"index": index, "reason": reason})
            if len(samples) < 5:
                samples.append({"index": index, "reason": reason})
    return {"status": "PASS" if not errors and checked == len(candles or []) and checked else "FAIL",
            "valid": not errors and checked == len(candles or []) and checked > 0,
            "candles_checked": checked, "error_count": len(errors), "errors": samples}


def _reference_ema(candles, period=20):
    """Independent EMA seeded with the first-period simple moving average."""
    if len(candles) < period:
        return None
    closes = [_number(row["close"], "CLOSE") for row in candles]
    value = sum(closes[:period], D(0)) / D(period)
    alpha = D(2) / D(period + 1)
    for close in closes[period:]:
        value = close * alpha + value * (D(1) - alpha)
    return value


def _reference_relative_volume(candles, lookback=20):
    """Current completed-bar volume divided by the preceding lookback average."""
    if len(candles) <= lookback:
        return None
    baseline = sum(
        (_number(row["volume"], "VOLUME") for row in candles[-lookback-1:-1]), D(0)
    ) / D(lookback)
    current = _number(candles[-1]["volume"], "VOLUME")
    return current / baseline if baseline else None


def _reference_atr(candles, period=14):
    if len(candles) < period:
        return None
    ranges = []
    for i, candle in enumerate(candles):
        high, low = _number(candle["high"], "HIGH"), _number(candle["low"], "LOW")
        previous_close = _number(candles[i - 1]["close"], "CLOSE") if i else _number(candle["close"], "CLOSE")
        ranges.append(max(high - low, abs(high - previous_close), abs(low - previous_close)))
    value = sum(ranges[:period], D(0)) / D(period)
    for current in ranges[period:]:
        value = (value * D(period - 1) + current) / D(period)
    return value


def _reference_vwap(candles):
    total_pv = D(0)
    total_volume = D(0)
    active_day = None
    for candle in candles:
        day = epoch_ist_date(candle["timestamp"])
        if active_day is not None and day != active_day:
            total_pv = total_volume = D(0)
        active_day = day
        typical = (_number(candle["high"], "HIGH") +
                   _number(candle["low"], "LOW") +
                   _number(candle["close"], "CLOSE")) / D(3)
        volume = _number(candle["volume"], "VOLUME")
        total_pv += typical * volume
        total_volume += volume
    return total_pv / total_volume if total_volume else None


def _reference_adx(candles, period=14):
    """Independent Wilder ADX reference using recursive smoothed DM/TR sums."""
    # ADX needs 2 * period completed candles: period directional-movement
    # observations to seed Wilder DM/TR, then period DX observations to seed ADX.
    if period < 1 or len(candles) < period * 2:
        return None

    directional = []
    for index in range(1, len(candles)):
        current, previous = candles[index], candles[index - 1]
        high = _number(current["high"], "HIGH")
        low = _number(current["low"], "LOW")
        previous_high = _number(previous["high"], "HIGH")
        previous_low = _number(previous["low"], "LOW")
        previous_close = _number(previous["close"], "CLOSE")
        upward = high - previous_high
        downward = previous_low - low
        plus_dm = upward if upward > downward and upward > 0 else D(0)
        minus_dm = downward if downward > upward and downward > 0 else D(0)
        true_range = max(high - low, abs(high - previous_close),
                         abs(low - previous_close))
        directional.append((plus_dm, minus_dm, true_range))

    smoothed_plus = sum((row[0] for row in directional[:period]), D(0))
    smoothed_minus = sum((row[1] for row in directional[:period]), D(0))
    smoothed_tr = sum((row[2] for row in directional[:period]), D(0))
    dx_values = []
    for index, (plus_dm, minus_dm, true_range) in enumerate(directional):
        if index >= period:
            smoothed_plus = smoothed_plus - smoothed_plus / D(period) + plus_dm
            smoothed_minus = smoothed_minus - smoothed_minus / D(period) + minus_dm
            smoothed_tr = smoothed_tr - smoothed_tr / D(period) + true_range
        # Wilder's first DX is available only after the initial period of DM/TR.
        if index < period - 1:
            continue
        denominator = smoothed_plus + smoothed_minus
        dx_values.append(
            D(0) if smoothed_tr == 0 or denominator == 0
            else abs(smoothed_plus - smoothed_minus) / denominator * D(100)
        )
    adx_value = sum(dx_values[:period], D(0)) / D(period)
    for current_dx in dx_values[period:]:
        adx_value = (adx_value * D(period - 1) + current_dx) / D(period)
    return adx_value
def verify_indicators(candles_5m, candles_15m, *, indicator_snapshot=None):
    """Verify the exact rolling snapshot consumed by Strategy against independent formulas."""
    try:
        reference_values = {
            "ema20": _reference_ema(candles_5m, 20),
            "atr14": _reference_atr(candles_5m, 14),
            "vwap": _reference_vwap(candles_5m),
            "relative_volume20": _reference_relative_volume(candles_5m, 20),
            "adx14_15m": _reference_adx(candles_15m, 14),
        }
        snapshot = indicator_snapshot if isinstance(indicator_snapshot, dict) else {}
        synchronized = (
            snapshot.get("status") == "READY"
            and snapshot.get("rolling_sync_status") == "SYNCED"
            and snapshot.get("indicator_source") == "CANDLE_STORE_COMPLETED_CANDLES"
            and int(snapshot.get("indicator_source_generation") or 0)
                == int(snapshot.get("generation") or -1)
            and int((snapshot.get("indicator_source_timestamps") or {}).get("5m") or 0)
                == normalize_epoch_seconds(candles_5m[-1]["timestamp"])
            and int((snapshot.get("indicator_source_timestamps") or {}).get("15m") or 0)
                == normalize_epoch_seconds(candles_15m[-1]["timestamp"])
            and int(snapshot.get("latest_5m_timestamp") or 0)
                == normalize_epoch_seconds(candles_5m[-1]["timestamp"])
            and int(snapshot.get("latest_15m_timestamp") or 0)
                == normalize_epoch_seconds(candles_15m[-1]["timestamp"])
        )
        snapshot_fields = {
            "ema20": "ema20", "atr14": "atr14", "vwap": "vwap",
            "relative_volume20": "relative_volume20", "adx14_15m": "adx14",
        }
        checks = {}
        for key, expected in reference_values.items():
            raw = snapshot.get(snapshot_fields[key]) if synchronized else None
            actual = _number(raw, key.upper()) if raw is not None else None
            if actual is None or expected is None:
                checks[key] = {"status": "UNAVAILABLE",
                               "reason": "ROLLING_SNAPSHOT_NOT_SYNCHRONIZED" if not synchronized
                                         else "INDICATOR_VALUE_UNAVAILABLE"}
                continue
            difference = abs(actual - expected)
            tolerance = max(D("0.00000001"), abs(expected) * D("0.0000000001"))
            checks[key] = {"status": "PASS" if difference <= tolerance else "FAIL",
                           "rolling_value": str(actual), "reference_value": str(expected),
                           "absolute_difference": str(difference)}
        valid = all(check["status"] == "PASS" for check in checks.values())
        return {"status": "PASS" if valid else "FAIL", "valid": valid, "checks": checks,
                "reference_values": {
                    key: str(value) if value is not None else None
                    for key, value in reference_values.items()
                },
                "method": "ROLLING_SNAPSHOT_VS_INDEPENDENT_DECIMAL_REFERENCE"}
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        return {"status": "FAIL", "valid": False, "checks": {},
                "failure_reason": str(exc) or "INDICATOR_VALIDATION_FAILED",
                "method": "ROLLING_SNAPSHOT_VS_INDEPENDENT_DECIMAL_REFERENCE"}

def validate_setup_decision(result, candles_5m, *, minimum_score, tick_size, candles_15m=None,
                            reference_indicators=None, historical_runway_policy=False):
    """Independently verify the arithmetic and trigger conditions of a SIGNAL.

    The optional historical policy validates the replay-only total-session ADR
    boundary and direction-filtered obstacle set. Both policies independently
    reconstruct session-range consumption, ADR exhaustion, execution buffers,
    and maximum-runway target alignment.
    """
    if str((result or {}).get("status", "")).upper() != "SIGNAL":
        return {"status": "NOT_APPLICABLE", "valid": True, "checks": {}}
    checks = {}
    try:
        side = str(result.get("side", "")).upper()
        if side not in {"LONG", "SHORT"}:
            raise ValueError("INVALID_SIGNAL_SIDE")
        if len(candles_5m) < 2:
            raise ValueError("INSUFFICIENT_TRIGGER_CANDLES")
        current, previous = candles_5m[-1], candles_5m[-2]
        session_date = epoch_ist_date(current["timestamp"])
        session_rows = [row for row in candles_5m
                        if epoch_ist_date(row["timestamp"]) == session_date]
        if normalize_epoch_seconds(result["trigger_bar_timestamp"]) != normalize_epoch_seconds(current["timestamp"]):
            raise ValueError("TRIGGER_TIMESTAMP_NOT_LATEST_COMPLETED_BAR")
        entry = _number(result["entry_reference"], "ENTRY")
        stop = _number(result["stop_loss"], "STOP")
        target = _number(result["target_price"], "TARGET")
        one_r = _number(result["one_r"], "ONE_R")
        runway_r = _number(result["runway_r"], "RUNWAY_R")
        if entry != _number(current["close"], "CLOSE"):
            raise ValueError("ENTRY_REFERENCE_DIFFERS_FROM_TRIGGER_CLOSE")
        if one_r != abs(entry - stop):
            raise ValueError("ONE_R_DOES_NOT_MATCH_STOP_DISTANCE")
        if runway_r < D("2"):
            raise ValueError("RUNWAY_BELOW_TWO_R")
        if side == "LONG" and not (stop < entry < target):
            raise ValueError("LONG_STOP_ENTRY_TARGET_ORDER_INVALID")
        if side == "SHORT" and not (target < entry < stop):
            raise ValueError("SHORT_STOP_ENTRY_TARGET_ORDER_INVALID")
        tick = _number(tick_size, "TICK_SIZE")
        if tick <= 0 or any((price / tick) != (price / tick).to_integral_value()
                            for price in (entry, stop, target)):
            raise ValueError("PRICE_NOT_ALIGNED_TO_INSTRUMENT_TICK")
        modules = result.get("module_scores") or {}
        weights = {"adx_momentum": D(25), "dual_relative_strength": D(25),
                   "time_of_day_rvol": D(20), "golden_retracement": D(15),
                   "candle_conviction_spread": D(15)}
        if set(modules) != set(weights):
            raise ValueError("INCOMPLETE_SCORE_COMPONENTS")
        recomputed = sum((_number(modules[key], key) * weight / D(100)
                          for key, weight in weights.items()), D(0))
        score = _number(result["score"], "SCORE")
        if abs(recomputed - score) > D("0.00000001"):
            raise ValueError("COMPOSITE_SCORE_MISMATCH")
        if score < _number(minimum_score, "MINIMUM_SCORE"):
            raise ValueError("SCORE_BELOW_REQUIRED_MINIMUM")
        checks["composite_score"] = "PASS"

        # Reuse the independent reference values already calculated for this
        # exact candidate candle snapshot. Standalone callers retain the safe
        # local fallback; production scanner avoids a second full calculation.
        reference_indicators = reference_indicators or {}
        atr_value = (
            _number(reference_indicators["atr14"], "REFERENCE_ATR14")
            if reference_indicators.get("atr14") is not None
            else _reference_atr(candles_5m, 14)
        )
        vwap_value = (
            _number(reference_indicators["vwap"], "REFERENCE_VWAP")
            if reference_indicators.get("vwap") is not None
            else _reference_vwap(candles_5m)
        )
        o = _number(current["open"], "OPEN")
        high = _number(current["high"], "HIGH")
        low = _number(current["low"], "LOW")
        close = _number(current["close"], "CLOSE")
        previous_high = _number(previous["high"], "PREVIOUS_HIGH")
        previous_low = _number(previous["low"], "PREVIOUS_LOW")
        if atr_value is None or atr_value <= 0 or vwap_value is None or high <= low:
            raise ValueError("TRIGGER_INDICATORS_UNAVAILABLE")
        body = abs(close - o) / (high - low)
        location = (close - low) / (high - low)
        if abs(close - vwap_value) > D("2.20") * atr_value:
            raise ValueError("TRIGGER_TOO_FAR_FROM_VWAP")
        if side == "LONG":
            trigger_valid = close > previous_high and close > o and body >= D(".50") and location >= D(".70")
        else:
            trigger_valid = close < previous_low and close < o and body >= D(".50") and location <= D(".30")
        if not trigger_valid:
            raise ValueError("TRIGGER_CANDLE_CONDITIONS_NOT_MET")
        checks["trigger_candle"] = "PASS"

        # Production scanner signals include setup_window and 15m candles.
        # Keep compatibility for older standalone callers that predate this contract.
        setup_window = result.get("setup_window")
        if setup_window is not None and candles_15m is not None:
            setup_window = result.get("setup_window") or {}
            impulse_len = int(setup_window.get("impulse_bars") or 0)
            pullback_len = int(setup_window.get("pullback_bars") or 0)
            if impulse_len not in (3, 4, 5) or pullback_len not in (1, 2, 3, 4):
                raise ValueError("INVALID_IMPULSE_PULLBACK_WINDOW_LENGTH")
            start = len(session_rows) - (impulse_len + pullback_len + 1)
            if start < 0 or not session_rows or normalize_epoch_seconds(session_rows[-1]["timestamp"]) != normalize_epoch_seconds(current["timestamp"]):
                raise ValueError("SETUP_WINDOW_NOT_IN_CURRENT_SESSION_CANDLES")
            impulse = session_rows[start:start + impulse_len]
            pullback = session_rows[start + impulse_len:-1]
            reconstructed_window = impulse + pullback + [current]
            stamps = [normalize_epoch_seconds(row["timestamp"]) for row in reconstructed_window]
            if len(impulse) != impulse_len or len(pullback) != pullback_len or any(
                    right-left != 300 for left, right in zip(stamps, stamps[1:])):
                raise ValueError("INDEPENDENT_SETUP_WINDOW_GAP_OR_LENGTH_MISMATCH")
            impulse_open = _number(impulse[0]["open"], "IMPULSE_OPEN")
            impulse_close = _number(impulse[-1]["close"], "IMPULSE_CLOSE")
            impulse_high = max(_number(row["high"], "IMPULSE_HIGH") for row in impulse)
            impulse_low = min(_number(row["low"], "IMPULSE_LOW") for row in impulse)
            if (side == "LONG" and impulse_close <= impulse_open) or (
                    side == "SHORT" and impulse_close >= impulse_open):
                raise ValueError("IMPULSE_DIRECTION_DOES_NOT_MATCH_SIGNAL_SIDE")
            if impulse_high <= impulse_low:
                raise ValueError("IMPULSE_RANGE_INVALID")
            reconstructed_pullback_low = min(_number(row["low"], "PULLBACK_LOW") for row in pullback)
            reconstructed_pullback_high = max(_number(row["high"], "PULLBACK_HIGH") for row in pullback)
            if side == "LONG":
                retracement = (impulse_high - reconstructed_pullback_low) / (impulse_high - impulse_low)
            else:
                retracement = (reconstructed_pullback_high - impulse_low) / (impulse_high - impulse_low)
            if not D("0.25") <= retracement <= D("0.60"):
                raise ValueError("INDEPENDENT_PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT")
            if candles_15m is None or len(candles_15m) < 30:
                raise ValueError("INDEPENDENT_15M_ADX_INPUT_UNAVAILABLE")
            adx_value = (
                _number(reference_indicators["adx14_15m"], "REFERENCE_ADX14_15M")
                if reference_indicators.get("adx14_15m") is not None
                else _reference_adx(candles_15m, 14)
            )
            if adx_value is None or adx_value < D("18"):
                raise ValueError("INDEPENDENT_15M_ADX_BELOW_18")
            checks["impulse_pullback_reconstruction"] = "PASS"
            checks["independent_15m_adx"] = "PASS"
            
        runway_inputs = result.get("runway_constraints")
        if not isinstance(runway_inputs, dict):
            raise ValueError("RUNWAY_CONSTRAINT_INPUTS_MISSING")
        pullback_low = _number(runway_inputs["pullback_low"], "PULLBACK_LOW")
        pullback_high = _number(runway_inputs["pullback_high"], "PULLBACK_HIGH")
        if setup_window is not None and candles_15m is not None:
            if pullback_low != reconstructed_pullback_low or pullback_high != reconstructed_pullback_high:
                raise ValueError("REPORTED_PULLBACK_EXTREMES_DO_NOT_MATCH_COMPLETED_CANDLES")
        atr14 = _number(runway_inputs["atr14"], "ATR14")
        atr_tolerance = max(D("0.00000001"), abs(atr_value) * D("0.0000000001"))
        if abs(atr14 - atr_value) > atr_tolerance:
            raise ValueError("REPORTED_RUNWAY_ATR_DIFFERS_FROM_INDEPENDENT_ATR")
        adr_abs = _number(runway_inputs["adr_abs"], "ADR_ABS")
        day_open = _number(runway_inputs["day_open"], "DAY_OPEN")
        session_high = _number(runway_inputs["session_high"], "SESSION_HIGH")
        session_low = _number(runway_inputs["session_low"], "SESSION_LOW")
        spread_raw = runway_inputs.get("spread_pct")
        spread_pct = D(0) if spread_raw is None else _number(spread_raw, "SPREAD_PCT")
        obstacles = [_number(value, "OBSTACLE") for value in runway_inputs.get("obstacles", [])]
        expected_structure = _independent_intraday_structure_evidence(candles_5m, candles_15m)
        reported_structure = {
            (str(item.get("timeframe")), str(item.get("kind")),
             int(item.get("timestamp")), _number(item.get("price"), "STRUCTURE_PRICE"))
            for item in runway_inputs.get("intraday_obstacle_evidence", [])
            if isinstance(item, dict)
        }
        if reported_structure != expected_structure:
            raise ValueError("INTRADAY_STRUCTURE_EVIDENCE_DOES_NOT_MATCH_COMPLETED_CANDLES")
        obstacle_values = set(obstacles)
        if historical_runway_policy:
            directional_kinds = (
                {"CONFIRMED_SWING_HIGH", "PROVISIONAL_RECENT_HIGH"}
                if side == "LONG" else
                {"CONFIRMED_SWING_LOW", "PROVISIONAL_RECENT_LOW"}
            )
            required_directional_prices = {
                price for _tf, kind, _stamp, price in expected_structure
                if kind in directional_kinds
            }
            if not required_directional_prices.issubset(obstacle_values):
                raise ValueError("DIRECTIONAL_INTRADAY_STRUCTURE_MISSING_FROM_RUNWAY_OBSTACLES")
            if spread_raw is not None:
                raise ValueError("HISTORICAL_SPREAD_MUST_REMAIN_UNKNOWN")
        elif any(price not in obstacle_values for _tf, _kind, _stamp, price in expected_structure):
            raise ValueError("INTRADAY_STRUCTURE_MISSING_FROM_RUNWAY_OBSTACLES")
        if atr14 <= 0 or adr_abs <= 0 or day_open <= 0 or session_high < session_low or spread_pct < 0:
            raise ValueError("RUNWAY_CONSTRAINT_INPUT_INVALID")
        observed_high=max(_number(row["high"],"SESSION_CANDLE_HIGH") for row in session_rows)
        observed_low=min(_number(row["low"],"SESSION_CANDLE_LOW") for row in session_rows)
        if session_high != observed_high or session_low != observed_low:
            raise ValueError("SESSION_RANGE_DOES_NOT_MATCH_COMPLETED_CANDLES")
        first_session_open = _number(session_rows[0]["open"], "FIRST_SESSION_OPEN")
        if day_open != first_session_open:
            raise ValueError("DAY_OPEN_DOES_NOT_MATCH_FIRST_COMPLETED_SESSION_CANDLE")
        raw_stop = (pullback_low - D("0.5") * atr14 if side == "LONG"
                    else pullback_high + D("0.5") * atr14)
        stop_rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
        expected_stop = (raw_stop / tick).to_integral_value(rounding=stop_rounding) * tick
        if ((side == "LONG" and expected_stop >= entry)
                or (side == "SHORT" and expected_stop <= entry) or expected_stop <= 0):
            raise ValueError("STOP_NOT_BEYOND_SETUP_INVALIDATION")
        from services.paper_risk_config import MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT
        minimum_stop_distance = max(
            atr14,
            entry * _number(MINIMUM_STOP_DISTANCE_PCT, "MINIMUM_STOP_DISTANCE_PCT") / D(100),
        )
        maximum_stop_distance = entry * _number(MAX_STOP_DISTANCE_PCT, "MAXIMUM_STOP_DISTANCE_PCT") / D(100)
        if minimum_stop_distance > maximum_stop_distance:
            raise ValueError("STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM")
        if abs(entry - expected_stop) < minimum_stop_distance:
            adjusted_stop = entry - minimum_stop_distance if side == "LONG" else entry + minimum_stop_distance
            expected_stop = (adjusted_stop / tick).to_integral_value(rounding=stop_rounding) * tick
        if stop != expected_stop:
            raise ValueError("STRUCTURAL_STOP_DOES_NOT_MATCH_PULLBACK_ATR_AND_MINIMUM_DISTANCE")
        if abs(entry - stop) > maximum_stop_distance:
            raise ValueError("STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM")
        session_range_consumed = session_high - session_low
        consumption_basis = str(runway_inputs.get("adr_consumption_basis") or "")
        reported_consumed = _number(runway_inputs.get("adr_consumed_range"), "ADR_CONSUMED_RANGE")
        if historical_runway_policy:
            if consumption_basis != "ENTRY_TO_DIRECTIONAL_ADR_BOUNDARY":
                raise ValueError("HISTORICAL_ADR_CONSUMPTION_BASIS_INVALID")
            expected_consumed = session_range_consumed
        elif consumption_basis == "FULL_SESSION_HIGH_LOW_RANGE":
            expected_consumed = session_range_consumed
        elif consumption_basis == "DIRECTIONAL_SESSION_EXTREME_FROM_OPEN":
            expected_consumed = (
                max(D(0), session_high - day_open) if side == "LONG"
                else max(D(0), day_open - session_low)
            )
        else:
            raise ValueError("ADR_CONSUMPTION_BASIS_INVALID")
        if reported_consumed != expected_consumed:
            raise ValueError("REPORTED_ADR_CONSUMPTION_DOES_NOT_MATCH_COMPLETED_SESSION_CANDLES")
        adr_capacity = D("0.85") * adr_abs
        reported_boundary = runway_inputs.get("adr_boundary_price")
        if historical_runway_policy:
            # Historical replay has no bid/ask or depth. Spread stays unknown,
            # so enforce exactly one instrument tick for obstacles and ADR.
            obstacle_buffer = tick
            expected_boundary = (
                session_low + adr_capacity if side == "LONG"
                else session_high - adr_capacity
            )
            if reported_boundary is None or _number(
                reported_boundary, "ADR_BOUNDARY_PRICE"
            ) != expected_boundary:
                raise ValueError("HISTORICAL_ADR_BOUNDARY_DOES_NOT_MATCH_SESSION_RANGE_BUDGET")
            expected_budget_exhausted = expected_consumed >= adr_capacity
            if expected_budget_exhausted:
                adr_remaining = D(0)
            else:
                raw_adr_runway = (
                    max(D(0), expected_boundary - entry) if side == "LONG"
                    else max(D(0), entry - expected_boundary)
                )
                adr_remaining = max(D(0), raw_adr_runway - obstacle_buffer)
        else:
            if reported_boundary is not None:
                raise ValueError("ADR_BOUNDARY_OVERRIDE_NOT_ALLOWED_OUTSIDE_HISTORICAL_POLICY")
            expected_budget_exhausted = expected_consumed >= adr_capacity
            obstacle_buffer = max(tick, entry * spread_pct / D(100))
            # Reserve the execution buffer from the remaining ADR budget too,
            # not only from explicit structural obstacle distances.
            adr_remaining = max(
                D(0), adr_capacity - expected_consumed - obstacle_buffer
            )
        if runway_inputs.get("adr_budget_exhausted") is not expected_budget_exhausted:
            raise ValueError("ADR_BUDGET_EXHAUSTION_FLAG_MISMATCH")
        reported_adr_buffer = _number(
            runway_inputs.get("adr_execution_buffer"), "ADR_EXECUTION_BUFFER"
        )
        if abs(reported_adr_buffer - obstacle_buffer) > D("0.00000001"):
            raise ValueError("REPORTED_ADR_EXECUTION_BUFFER_DOES_NOT_MATCH_POLICY")
        forward = ([max(D(0), level - entry - obstacle_buffer) for level in obstacles if level > entry]
                   if side == "LONG" else
                   [max(D(0), entry - level - obstacle_buffer) for level in obstacles if level < entry])
        available_runway = min(min(forward), adr_remaining) if forward else adr_remaining
        if available_runway <= 0 or available_runway / one_r < D("2"):
            raise ValueError("INDEPENDENT_MINIMUM_2R_RUNWAY_FAILED")
        reported_adr_runway = _number(
            runway_inputs.get("adr_runway_from_entry"), "ADR_RUNWAY_FROM_ENTRY"
        )
        if abs(reported_adr_runway - adr_remaining) > D("0.00000001"):
            raise ValueError("REPORTED_ADR_RUNWAY_DOES_NOT_MATCH_INDEPENDENT_RECALCULATION")
        expected_runway_r = available_runway / one_r
        if abs(runway_r - expected_runway_r) > D("0.00000001"):
            raise ValueError("REPORTED_RUNWAY_R_DOES_NOT_MATCH_INDEPENDENT_RECALCULATION")
        # Independently reproduce the strategy helper's maximum-runway
        # target for both live and historical decisions. LONG targets round
        # down and SHORT targets round up to avoid exceeding available runway.
        target_raw = entry + available_runway if side == "LONG" else entry - available_runway
        target_rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
        expected_target = (
            (target_raw / tick).to_integral_value(rounding=target_rounding) * tick
        )
        if target != expected_target:
            raise ValueError("TARGET_DOES_NOT_MATCH_TICK_ALIGNED_MAXIMUM_RUNWAY")
        target_distance = abs(target - entry)
        if target_distance < D("2") * one_r or target_distance > available_runway:
            raise ValueError("TARGET_OUTSIDE_INDEPENDENT_2R_RUNWAY_BOUNDARY")
        checks["price_and_risk_arithmetic"] = "PASS"
        checks["session_range_adr_consumption"] = "PASS"
        checks["spread_adjusted_obstacle_buffer"] = "PASS"
        checks["independent_2r_runway"] = "PASS"
        checks["target_within_runway_boundary"] = "PASS"

        return {"status": "PASS", "valid": True, "checks": checks,
                "method": "INDEPENDENT_TRIGGER_SCORE_AND_RISK_ARITHMETIC"}
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        return {"status": "FAIL", "valid": False, "checks": checks,
                "failure_reason": str(exc) or "DECISION_VALIDATION_FAILED",
                "method": "INDEPENDENT_TRIGGER_SCORE_AND_RISK_ARITHMETIC"}


def verify_decision_replay(original, replay):
    """Check that the setup engine reproduces the same decision from identical inputs.

    This is a deterministic consistency check, not a second independent strategy.
    SIGNALs must additionally pass validate_setup_decision's independent math checks.
    """
    keys = ("status", "reason", "side", "score", "module_scores",
            "setup_diagnostics", "setup_window", "entry_reference", "stop_loss",
            "target_price", "one_r", "runway_r")
    differences = [key for key in keys if (original or {}).get(key) != (replay or {}).get(key)]
    return {"status": "FAIL" if differences else "PASS", "valid": not differences,
            "mismatched_fields": differences,
            "method": "DETERMINISTIC_DECISION_REPLAY"}
