"""Point-in-time market context calculations; no external or synthetic data."""
from decimal import Decimal
from datetime import date, datetime, time
from services.strategy_engine import ema,dec,atr,adx
from core.time_utils import epoch_ist_date,epoch_datetime,normalize_epoch_seconds,IST

def daily_return(candles,lookback=20):
    if len(candles)<=lookback:return None
    old=dec(candles[-lookback-1]["close"]);new=dec(candles[-1]["close"])
    return (new/old-1)*100 if old>0 else None

def relative_strength_score(stock_daily,index_daily,lookback=20):
    sr,ir=daily_return(stock_daily,lookback),daily_return(index_daily,lookback)
    if sr is None or ir is None:return None
    excess=sr-ir
    return max(Decimal(0),min(Decimal(100),Decimal(50)+excess*Decimal(8)))

def liquidity_score_from_average_turnover(average_turnover, spread_pct=None):
    """Canonical turnover-only 0-100 ranking component; spread is scored elsewhere."""
    turnover = dec(average_turnover)
    if turnover < 0:
        raise ValueError("average_turnover must be non-negative")
    return min(Decimal(100), turnover / Decimal("50000000") * 100)


def liquidity_score(daily, quote, lookback=20):
    """Compatibility wrapper around the canonical turnover-only component."""
    if len(daily) < lookback:
        return None
    turnovers = [dec(row["close"]) * dec(row["volume"]) for row in daily[-lookback:]]
    average_turnover = sum(turnovers, Decimal(0)) / Decimal(len(turnovers))
    return liquidity_score_from_average_turnover(average_turnover)
def adr_score_from_average_range_pct(average_range_pct):
    """Canonical 0-100 ADR ranking score from average daily range percentage."""
    if average_range_pct is None:
        return None
    average = dec(average_range_pct)
    return max(Decimal(0), min(Decimal(100),
        (average - Decimal("1")) * Decimal(40)))


def adr_score(daily,lookback=14):
    """Compatibility wrapper using the canonical ADR score formula."""
    if len(daily)<lookback:return None
    vals=[]
    for x in daily[-lookback:]:
        close=dec(x["close"])
        if close<=0:return None
        vals.append((dec(x["high"])-dec(x["low"]))/close*100)
    avg=sum(vals,Decimal(0))/len(vals)
    return adr_score_from_average_range_pct(avg)

from bisect import bisect_right
from functools import lru_cache


@lru_cache(maxsize=2048)
def _session_volume_prefixes(rows, session_open_time=time(9, 15)):
    """Cache cumulative volume for a validated, immutable session candle set."""
    try:
        normalized = sorted(
            (normalize_epoch_seconds(stamp), Decimal(str(volume)))
            for stamp, volume in rows
        )
        if not normalized:
            return (), ()
        stamps = tuple(stamp for stamp, _ in normalized)
        if len(stamps) != len(set(stamps)):
            return (), ()
        first_local = epoch_datetime(stamps[0]).astimezone(IST)
        if first_local.time().replace(tzinfo=None) != session_open_time:
            return (), ()
        cumulative = []
        total = Decimal(0)
        previous = None
        for stamp, volume in normalized:
            if previous is not None and stamp - previous != 300:
                break
            if not volume.is_finite() or volume < 0 or volume != volume.to_integral_value():
                break
            total += volume
            cumulative.append(total)
            previous = stamp
        return stamps[:len(cumulative)], tuple(cumulative)
    except (TypeError, ValueError, ArithmeticError):
        return (), ()


def time_of_day_relative_volume_diagnostic(
    candles, *, lookback=20, current_cumulative_volume=None, current_timestamp=None,
    expected_sessions=None, special_sessions=None, holidays=None,
):
    """Return strict same-time RVOL using a verified live cumulative-volume anchor.

    When supplied, current_cumulative_volume is the FYERS cumulative session
    volume captured at the end of the latest verified 5m bucket. Historical
    reference sessions still require a complete 09:15 prefix; the current
    session no longer depends on reconstructing every earlier live 5m volume.
    """
    diagnostics = {
        "status": "UNAVAILABLE", "reason": None, "current_session": {},
        "reference_sessions_required": int(lookback), "reference_sessions_valid": 0,
        "reference_sessions_rejected": [], "reference_sessions_accepted": [],
    }
    if lookback < 20:
        diagnostics["reason"] = "LOOKBACK_BELOW_MINIMUM_20_SESSIONS"
        return {"value": None, "diagnostics": diagnostics}
    if not candles:
        diagnostics["reason"] = "NO_CANDLES"
        return {"value": None, "diagnostics": diagnostics}
    try:
        normalized = [(normalize_epoch_seconds(row["timestamp"]), str(row["volume"])) for row in candles]
        normalized.sort(key=lambda item: item[0])
        stamps = [stamp for stamp, _ in normalized]
        if len(stamps) != len(set(stamps)):
            diagnostics["reason"] = "DUPLICATE_CANDLE_TIMESTAMPS"
            return {"value": None, "diagnostics": diagnostics}
        if current_cumulative_volume is None and current_timestamp is None:
            current_stamp = stamps[-1]
        elif current_cumulative_volume is None or current_timestamp is None:
            diagnostics["reason"] = "CURRENT_CUMULATIVE_VOLUME_AND_TIMESTAMP_REQUIRED_TOGETHER"
            return {"value": None, "diagnostics": diagnostics}
        else:
            current_stamp = normalize_epoch_seconds(current_timestamp)
            if current_stamp not in stamps:
                diagnostics["reason"] = "CURRENT_5M_TIMESTAMP_MISSING_FROM_CANDLE_SNAPSHOT"
                return {"value": None, "diagnostics": diagnostics}
        current_local = epoch_datetime(current_stamp).astimezone(IST)
        current_clock = current_local.time().replace(tzinfo=None)
        current_minutes = current_clock.hour * 60 + current_clock.minute
        from services.exchange_calendar import nse_session_schedule
        current_schedule = nse_session_schedule(
            current_local.date(), holidays, special_sessions
        ) if special_sessions is not None or holidays is not None else None
        if ((special_sessions is not None or holidays is not None)
                and current_schedule is None):
            diagnostics["reason"] = "CURRENT_DATE_IS_NOT_A_VERIFIED_NSE_SESSION"
            return {"value": None, "diagnostics": diagnostics}
        current_open = current_schedule["open_time"] if current_schedule else time(9, 15)
        current_close = current_schedule["close_time"] if current_schedule else time(15, 30)
        start_minutes = current_open.hour * 60 + current_open.minute
        if current_minutes < start_minutes or (current_minutes - start_minutes) % 5:
            diagnostics["reason"] = "LATEST_CANDLE_NOT_ON_5M_SESSION_GRID"
            return {"value": None, "diagnostics": diagnostics}
        if current_clock >= current_close:
            diagnostics["reason"] = "LATEST_CANDLE_OUTSIDE_VERIFIED_SESSION"
            return {"value": None, "diagnostics": diagnostics}
        expected = (current_minutes - start_minutes) // 5 + 1
        grouped = {}
        for stamp, volume in normalized:
            grouped.setdefault(epoch_ist_date(stamp), []).append((stamp, volume))

        def inspect_prefix(day, rows):
            if not rows:
                return None, {"reason": "SESSION_MISSING", "observed_bars": 0}
            try:
                parsed_all = sorted((normalize_epoch_seconds(stamp), str(volume)) for stamp, volume in rows)
                all_stamps = [stamp for stamp, _ in parsed_all]
                if len(all_stamps) != len(set(all_stamps)):
                    return None, {"reason": "DUPLICATE_SESSION_TIMESTAMPS"}
                regular = []
                excluded_extended = []
                for stamp, raw_volume in parsed_all:
                    local_stamp = epoch_datetime(stamp).astimezone(IST)
                    clock = local_stamp.time().replace(tzinfo=None)
                    if (
                        local_stamp.date() != day or clock.second or clock.microsecond
                        or clock.minute % 5
                    ):
                        return None, {
                            "reason": "INVALID_REFERENCE_SESSION_BAR_TIMESTAMP",
                            "timestamp": stamp,
                        }
                    schedule = nse_session_schedule(day, holidays, special_sessions) if special_sessions is not None or holidays is not None else None
                    if (special_sessions is not None or holidays is not None) and schedule is None:
                        return None, {"reason": "DATE_IS_NOT_A_VERIFIED_NSE_SESSION"}
                    session_open_time = schedule["open_time"] if schedule else time(9, 15)
                    session_close_time = schedule["close_time"] if schedule else time(15, 30)
                    if session_open_time <= clock < session_close_time:
                        regular.append((stamp, raw_volume))
                    elif clock in (time(15, 30), time(15, 35)):
                        # FYERS can expose extended bars after the equity cash session.
                        excluded_extended.append(stamp)
                    else:
                        return None, {
                            "reason": "BAR_OUTSIDE_REGULAR_SESSION_NOT_RECOGNIZED_AS_EXTENDED",
                            "timestamp": stamp,
                        }
                if len(excluded_extended) > 2:
                    return None, {
                        "reason": "TOO_MANY_EXTENDED_SESSION_BARS",
                        "excluded_extended_session_timestamps": excluded_extended,
                    }
                parsed = regular
                day_stamps = [stamp for stamp, _ in parsed]
                if not day_stamps:
                    return None, {"reason": "SESSION_MISSING", "observed_bars": 0}
                first_local = epoch_datetime(day_stamps[0]).astimezone(IST)
                if first_local.time().replace(tzinfo=None) != session_open_time:
                    return None, {"reason": "MISSING_SESSION_OPENING_BAR", "first_timestamp": day_stamps[0]}
                # Only historical reference sessions must be complete. The
                # current replay session is intentionally a point-in-time prefix;
                # requiring 72 bars here suppresses every pre-close RVOL reading.
                expected_reference_bars = int(schedule["expected_candles"]) if schedule else 75
                minimum_reference_bars = expected_reference_bars if schedule else 72
                if day != current_day and not minimum_reference_bars <= len(parsed) <= expected_reference_bars:
                    return None, {
                        "reason": "REFERENCE_SESSION_BAR_COUNT_OUTSIDE_VERIFIED_SCHEDULE",
                        "observed_bars": len(parsed), "minimum_bars": minimum_reference_bars,
                        "maximum_bars": expected_reference_bars,
                        "excluded_extended_session_timestamps": excluded_extended,
                    }
                if day == current_day and len(parsed) > expected:
                    return None, {
                        "reason": "CURRENT_SESSION_CONTAINS_BARS_AFTER_POINT_IN_TIME_CUTOFF",
                        "observed_bars": len(parsed), "expected_bars": expected,
                    }
                # Only regular-session candles feed the immutable prefix cache.
                prefix_stamps, cumulative_prefix = _session_volume_prefixes(tuple(parsed), session_open_time)
                cumulative = Decimal(0)
                for index in range(expected):
                    expected_stamp = day_stamps[0] + 300 * index
                    if index >= len(parsed):
                        return None, {"reason": "INCOMPLETE_SESSION_PREFIX", "observed_bars": index,
                                      "expected_bars": expected, "first_missing_timestamp": expected_stamp}
                    stamp, raw_volume = parsed[index]
                    if stamp != expected_stamp:
                        return None, {"reason": "GAP_IN_SESSION_PREFIX", "observed_bars": index,
                                      "expected_bars": expected, "expected_timestamp": expected_stamp,
                                      "observed_timestamp": stamp, "first_missing_timestamp": expected_stamp}
                    if isinstance(raw_volume, bool):
                        return None, {"reason": "INVALID_SESSION_VOLUME", "timestamp": stamp}
                    volume = Decimal(str(raw_volume))
                    if not volume.is_finite() or volume < 0 or volume != volume.to_integral_value():
                        return None, {"reason": "INVALID_SESSION_VOLUME", "timestamp": stamp}
                    cumulative += volume
                if len(prefix_stamps) < expected or len(cumulative_prefix) < expected:
                    return None, {"reason": "INVALID_SESSION_PREFIX", "observed_bars": len(prefix_stamps),
                                  "expected_bars": expected}
                cumulative = cumulative_prefix[expected - 1]
                if cumulative <= 0:
                    return None, {"reason": "NON_POSITIVE_CUMULATIVE_VOLUME", "observed_bars": expected}
                return cumulative, {"reason": None, "observed_bars": len(parsed),
                                    "regular_session_bars": len(parsed), "expected_bars": expected,
                                    "excluded_extended_session_bars": len(excluded_extended),
                                    "excluded_extended_session_timestamps": excluded_extended,
                                    "first_timestamp": day_stamps[0], "last_timestamp": day_stamps[expected-1],
                                    "cumulative_volume": str(cumulative)}
            except (TypeError, ValueError, ArithmeticError):
                return None, {"reason": "INVALID_TIMESTAMP_OR_VOLUME"}


        current_day = current_local.date()
        if current_cumulative_volume is None:
            current_volume, current_detail = inspect_prefix(
                current_day, grouped.get(current_day, ())
            )
            diagnostics["current_session"] = current_detail
            if current_volume is None:
                diagnostics["reason"] = "CURRENT_SESSION_" + str(current_detail.get("reason"))
                return {"value": None, "diagnostics": diagnostics}
        else:
            current_volume = Decimal(str(current_cumulative_volume))
            if (not current_volume.is_finite() or current_volume <= 0
                    or current_volume != current_volume.to_integral_value()):
                diagnostics["reason"] = "INVALID_SOCKET_CUMULATIVE_SESSION_VOLUME"
                return {"value": None, "diagnostics": diagnostics}
            diagnostics["current_session"] = {
                "reason": None,
                "source": "FYERS_SOCKET_CUMULATIVE_VOLUME",
                "timestamp": current_stamp,
                "expected_bars": expected,
                "cumulative_volume": str(current_volume),
            }
        if expected_sessions is not None:
            required_days = [date.fromisoformat(str(day)) for day in expected_sessions[-lookback:]]
            if len(required_days) != lookback or required_days != sorted(set(required_days)):
                diagnostics["reason"] = "INVALID_EXPECTED_REFERENCE_SESSION_LIST"
                return {"value": None, "diagnostics": diagnostics}
        else:
            # Without an exchange calendar, use the latest observed prior
            # session dates; never silently skip a malformed recent session
            # and substitute an older session.
            required_days = sorted((day for day in grouped if day < current_day), reverse=True)[:lookback]
            required_days.reverse()
        valid = []
        rejected = []
        for day in required_days:
            if day not in grouped:
                detail = {"reason": "EXPECTED_REFERENCE_SESSION_MISSING"}
                rejected.append({"session_date": day.isoformat(), **detail})
                continue
            volume, detail = inspect_prefix(day, grouped[day])
            if volume is not None:
                valid.append(volume)
                diagnostics["reference_sessions_accepted"].append({
                    "session_date": day.isoformat(),
                    "regular_session_bars": detail.get("regular_session_bars"),
                    "excluded_extended_session_bars": detail.get("excluded_extended_session_bars", 0),
                    "excluded_extended_session_timestamps": detail.get("excluded_extended_session_timestamps", []),
                })
            else:
                rejected.append({"session_date": day.isoformat(), **detail})
        diagnostics["reference_sessions_valid"] = len(valid)
        diagnostics["reference_sessions_rejected"] = rejected[:10]
        if rejected or len(valid) < lookback:
            diagnostics["reason"] = "INSUFFICIENT_VALID_REFERENCE_SESSIONS"
            return {"value": None, "diagnostics": diagnostics}
        average = sum(valid, Decimal(0)) / Decimal(lookback)
        if average <= 0:
            diagnostics["reason"] = "NON_POSITIVE_REFERENCE_VOLUME_AVERAGE"
            return {"value": None, "diagnostics": diagnostics}
        diagnostics["status"] = "VALID"
        diagnostics["reference_volume_average"] = str(average)
        return {"value": current_volume / average, "diagnostics": diagnostics}
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        diagnostics["reason"] = "INVALID_RVOL_INPUT: " + str(exc)[:120]
        return {"value": None, "diagnostics": diagnostics}


def time_of_day_relative_volume(candles, *, lookback=20, expected_sessions=None,
                                special_sessions=None, holidays=None):
    """Strict RVOL value wrapper; callers may supply verified NSE sessions."""
    return time_of_day_relative_volume_diagnostic(
        candles, lookback=lookback, expected_sessions=expected_sessions,
        special_sessions=special_sessions, holidays=holidays
    )["value"]

def breadth_percentage(advancers,decliners,observations=None):
    """Use every observed constituent, including unchanged symbols, in breadth."""
    up,down=int(advancers),int(decliners)
    total=up+down if observations is None else int(observations)
    if up<0 or down<0 or total<=0 or up+down>total:
        return None
    return Decimal(up)/Decimal(total)*100

def market_regime(index_5m,index_15m,vix_value,breadth_advancers,breadth_decliners,
                  breadth_observations=None,*,breadth_total=None,historical_indicator_evidence=None):
    """Classify regime from completed FYERS candles using directional v21.9 rules."""
    def blocked(reason, **extra):
        # Keep blocked-state diagnostics machine-readable for the scanner UI and
        # audit trail. A missing input must never appear as an unexplained
        # "ABNORMAL MARKET" or be mistaken for an indicator pass.
        details = list(extra.pop("classification_reasons", []) or [])
        if reason not in details:
            details.insert(0, reason)
        return {
            "regime": "ABNORMAL_MARKET",
            "entries_allowed": False,
            "reason": reason,
            "classification_reasons": details,
            "block_reasons": details,
            **extra,
        }
    if len(index_5m)<60 or len(index_15m)<30 or vix_value is None:
        return blocked("INSUFFICIENT_INDEX_OR_VIX_DATA")
    try:
        session_date=epoch_ist_date(index_15m[-1]["timestamp"])
        today15=[x for x in index_15m if epoch_ist_date(x["timestamp"])==session_date]
        today5=[x for x in index_5m if epoch_ist_date(x["timestamp"])==session_date]
        stamps15=[normalize_epoch_seconds(x["timestamp"]) for x in today15]
        first15=epoch_datetime(stamps15[0]).astimezone(IST)
    except (KeyError,IndexError,TypeError,ValueError,OverflowError):
        return blocked("INVALID_INDEX_CANDLE_TIMESTAMP")
    if len(today15)<1 or not today5:
        return blocked("CURRENT_SESSION_INDEX_CANDLES_UNAVAILABLE")
    if first15.time().replace(tzinfo=None)!=time(9,15):
        return blocked("MISSING_FIRST_15M_SESSION_CANDLE")
    if any(b-a!=900 for a,b in zip(stamps15,stamps15[1:])):
        return blocked("GAP_IN_CURRENT_SESSION_15M_CANDLES")
    try:
        stamps5=[normalize_epoch_seconds(x["timestamp"]) for x in today5]
        first5=epoch_datetime(stamps5[0]).astimezone(IST)
        if first5.time().replace(tzinfo=None)!=time(9,15):
            return blocked("MISSING_FIRST_5M_SESSION_CANDLE")
        if any(b-a!=300 for a,b in zip(stamps5,stamps5[1:])):
            return blocked("GAP_IN_CURRENT_SESSION_5M_CANDLES")
    except (KeyError,IndexError,TypeError,ValueError,OverflowError):
        return blocked("INVALID_CURRENT_SESSION_5M_TIMESTAMPS")
    if historical_indicator_evidence is None:
        closes15=[dec(x["close"]) for x in index_15m]
        e20=ema(closes15,20)
        adx_values=adx(index_15m,14)
        atr_values=atr(index_5m,14)
        valid_atr=[x for x in atr_values if x is not None and x>0]
    else:
        # Historical replay supplies point-in-time recursive values. The live
        # path continues to calculate its indicators from its candle input.
        e20=[historical_indicator_evidence.get("ema20_previous"),
             historical_indicator_evidence.get("ema20")]
        adx_values=[historical_indicator_evidence.get("adx14")]
        valid_atr=list(historical_indicator_evidence.get("atr14_sample") or [])
    if len(valid_atr)<40 or e20[-1] is None or e20[-2] is None or adx_values[-1] is None:
        return blocked("INDICATOR_WARMUP_OR_ATR_HISTORY")
    tr=Decimal(0);plus=Decimal(0);minus=Decimal(0)
    recent=index_15m[-15:]
    if len(recent)<15:return blocked("DMI_WARMUP")
    for i in range(1,len(recent)):
        cur,prev=recent[i],recent[i-1]
        up=dec(cur["high"])-dec(prev["high"])
        down=dec(prev["low"])-dec(cur["low"])
        plus+=max(up,Decimal(0)) if up>down and up>0 else Decimal(0)
        minus+=max(down,Decimal(0)) if down>up and down>0 else Decimal(0)
        tr+=max(dec(cur["high"])-dec(cur["low"]),
                abs(dec(cur["high"])-dec(prev["close"])),
                abs(dec(cur["low"])-dec(prev["close"])))
    if tr<=0:return blocked("DMI_TRUE_RANGE_INVALID")
    plus_di=plus/tr*100
    minus_di=minus/tr*100
    adx_now=adx_values[-1]
    atr_now=valid_atr[-1]
    atr_sample=valid_atr[-100:]
    less=sum(1 for x in atr_sample if x<atr_now)
    equal=sum(1 for x in atr_sample if x==atr_now)
    atr_percentile=(Decimal(less)+Decimal(equal)/Decimal(2))/Decimal(len(atr_sample))*100
    vix=dec(vix_value)
    if breadth_total is not None:
        if breadth_observations is not None and int(breadth_total)!=int(breadth_observations):
            return blocked("BREADTH_DENOMINATOR_CONFLICT")
        breadth_observations=breadth_total
    breadth=breadth_percentage(breadth_advancers,breadth_decliners,breadth_observations)
    if breadth is None:return blocked("BREADTH_UNAVAILABLE")
    total=int(breadth_observations if breadth_observations is not None else int(breadth_advancers)+int(breadth_decliners))
    unchanged=total-int(breadth_advancers)-int(breadth_decliners)
    session_open=dec(today15[0]["open"])
    price=dec(today15[-1]["close"])
    # Historical replay requires genuinely directional EMA movement. Preserve
    # the established live classification semantics; a flat EMA is neither
    # rising nor falling in the point-in-time historical regime timeline.
    if historical_indicator_evidence is None:
        slope_up=e20[-1]>=e20[-2]
        slope_down=e20[-1]<=e20[-2]
    else:
        slope_up=e20[-1]>e20[-2]
        slope_down=e20[-1]<e20[-2]
    common={"breadth_pct":str(breadth),"breadth_observations":total,"breadth_total":total,"breadth_unchanged":unchanged,"india_vix":str(vix),
      "index_ema20_15m":str(e20[-1]),"index_ema20_slope_up":slope_up,
      "index_adx14_15m":str(adx_now),"plus_di14":str(plus_di),"minus_di14":str(minus_di),
      "atr14_5m":str(atr_now),"atr_percentile":str(atr_percentile),
      "session_open":str(session_open),"last_completed_close":str(price),
      "session_date":session_date.isoformat()}
    if atr_percentile>=Decimal("92") or vix>=Decimal("25"):
        volatility_blockers=[]
        if atr_percentile>=Decimal("92"):
            volatility_blockers.append("ATR_PERCENTILE_AT_OR_ABOVE_92")
        if vix>=Decimal("25"):
            volatility_blockers.append("INDIA_VIX_AT_OR_ABOVE_25")
        return common|{"regime":"HIGH_VOLATILITY","entries_allowed":False,
          "reason":"ATR_PERCENTILE_OR_INDIA_VIX_LIMIT",
          "classification_reasons":volatility_blockers,
          "block_reasons":list(volatility_blockers)}
    bull=price>session_open and slope_up and plus_di>minus_di
    bear=price<session_open and slope_down and minus_di>plus_di
    if bull and adx_now>=Decimal("22") and breadth>=Decimal("53"):
        regime="STRONG_BULLISH"
    elif bull and ((Decimal("18")<=adx_now<Decimal("22") and breadth>=Decimal("50"))
          or (adx_now>=Decimal("22") and Decimal("50")<=breadth<Decimal("53"))):
        regime="WEAK_BULLISH"
    elif bear and adx_now>=Decimal("22") and breadth<=Decimal("47"):
        regime="STRONG_BEARISH"
    elif bear and ((Decimal("18")<=adx_now<Decimal("22") and breadth<Decimal("50"))
          or (adx_now>=Decimal("22") and Decimal("47")<breadth<Decimal("50"))):
        regime="WEAK_BEARISH"
    else:
        regime="SIDEWAYS"
    entries=regime in {"STRONG_BULLISH","WEAK_BULLISH","STRONG_BEARISH","WEAK_BEARISH"} and vix<Decimal("20")
    blockers=[]
    if regime=="SIDEWAYS":
        if price<=session_open: blockers.append("NIFTY_NOT_ABOVE_SESSION_OPEN")
        if price>=session_open: blockers.append("NIFTY_NOT_BELOW_SESSION_OPEN")
        if not slope_up: blockers.append("EMA20_NOT_RISING")
        if not slope_down: blockers.append("EMA20_NOT_FALLING")
        if plus_di<=minus_di: blockers.append("PLUS_DI_NOT_ABOVE_MINUS_DI")
        if minus_di<=plus_di: blockers.append("MINUS_DI_NOT_ABOVE_PLUS_DI")
        if adx_now<Decimal("18"): blockers.append("ADX_BELOW_18")
        if breadth<Decimal("50"): blockers.append("BREADTH_BELOW_50_PERCENT")
        if breadth>=Decimal("50"): blockers.append("BREADTH_NOT_BELOW_50_PERCENT")
    elif regime=="HIGH_VOLATILITY":
        if atr_percentile>=Decimal("92"): blockers.append("ATR_PERCENTILE_AT_OR_ABOVE_92")
        if vix>=Decimal("25"): blockers.append("INDIA_VIX_AT_OR_ABOVE_25")
    elif not entries and vix>=Decimal("20"):
        blockers.append("INDIA_VIX_AT_OR_ABOVE_ENTRY_LIMIT_20")
    return common|{"regime":regime,"entries_allowed":entries,
      "volatility_risk":"NORMAL" if vix<Decimal("20") else "REDUCED",
      "classification_reasons":blockers,
      "reason":"Completed 15-minute EMA20, ADX/+DI/-DI, 5-minute ATR percentile and current-session breadth."}
