"""Central authority checks for PAPER entries.

Automatic paper mode requires no per-trade owner approval and never routes
broker orders. It checks this symbol's fresh quote and completed local candles,
the explicit kill switch and paper-only mode. The paper broker separately
rechecks the NSE session and account risk limits atomically before commit.
Non-automatic entry paths retain the verified release and calibration gates.
"""
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
from datetime import datetime, timezone
from core.database import connect
from monitoring.data_quality import assess_quality
from recovery.kill_switch import entries_blocked
import os
from pathlib import Path
from services.paper_risk_config import RISK_PER_TRADE_PCT, MAX_OPEN_POSITIONS

BLOCKING_RISK={"CALIBRATION_FAILURE","STALE","REQUIRES_REVIEW","DEGRADED"}
BLOCKING_HEALTH={"DEGRADED","SUSPENDED","REVIEW_REQUIRED"}

def _validate_signal_setup_from_candles(signal: dict, session_rows: list, expected_timestamp: int, active_generation: int) -> dict:
    """Independently recompute the proposed impulse/pullback/trigger from Candle Store OHLC."""
    if not isinstance(signal, dict):
        return {"valid": False, "reason": "SIGNAL_EVIDENCE_MISSING"}
    try:
        side = signal["side"]

        def whole_integer(value, field):
            if isinstance(value, bool):
                raise ValueError(field + "_INVALID")
            parsed = Decimal(str(value))
            if not parsed.is_finite() or parsed != parsed.to_integral_value():
                raise ValueError(field + "_INVALID")
            return int(parsed)

        if whole_integer(signal.get("trigger_bar_timestamp"), "SIGNAL_TRIGGER_TIMESTAMP") != expected_timestamp:
            return {"valid": False, "reason": "SIGNAL_TRIGGER_TIMESTAMP_MISMATCH"}
        setup = signal["setup_window"]
        impulse_len = whole_integer(setup["impulse_bars"], "SIGNAL_IMPULSE_BARS")
        pullback_len = whole_integer(setup["pullback_bars"], "SIGNAL_PULLBACK_BARS")
        if side not in {"LONG", "SHORT"} or not 3 <= impulse_len <= 5 or not 1 <= pullback_len <= 4:
            raise ValueError("SIGNAL_SETUP_WINDOW_INVALID")
        ordered = sorted(
            [row for row in session_rows if int(row.get("timestamp", -1)) <= expected_timestamp],
            key=lambda row: int(row["timestamp"]),
        )
        needed = impulse_len + pullback_len + 1
        if len(ordered) < needed or int(ordered[-1]["timestamp"]) != expected_timestamp:
            return {"valid": False, "reason": "SIGNAL_SETUP_CANDLE_WINDOW_UNAVAILABLE"}
        window = ordered[-needed:]
        stamps = [int(row["timestamp"]) for row in window]
        if any(right-left != 300 for left, right in zip(stamps, stamps[1:])):
            return {"valid": False, "reason": "SIGNAL_SETUP_CANDLE_GAP"}
        for row in window:
            if (row.get("complete") is not True
                    or row.get("source") != "LOCAL_1M_AGGREGATION"
                    or row.get("store_ingest_source") != "FYERS_SOCKET_CANDLE_BUILDER"
                    or int(row.get("feed_generation") or 0) != active_generation):
                return {"valid": False, "reason": "SIGNAL_SETUP_CANDLE_PROVENANCE_INVALID"}
        impulse = window[:impulse_len]
        pullback = window[impulse_len:-1]
        trigger = window[-1]
        previous = window[-2]
        for row in window:
            o, h, low, close = (Decimal(str(row[key])) for key in ("open", "high", "low", "close"))
            if not all(value.is_finite() and value > 0 for value in (o, h, low, close)) or h < max(o, close) or low > min(o, close) or h < low:
                return {"valid": False, "reason": "SIGNAL_SETUP_OHLC_INVALID"}
        impulse_open = Decimal(str(impulse[0]["open"]))
        impulse_close = Decimal(str(impulse[-1]["close"]))
        if (side == "LONG" and impulse_close <= impulse_open) or (side == "SHORT" and impulse_close >= impulse_open):
            return {"valid": False, "reason": "SIGNAL_IMPULSE_DIRECTION_MISMATCH"}
        impulse_high = max(Decimal(str(row["high"])) for row in impulse)
        impulse_low = min(Decimal(str(row["low"])) for row in impulse)
        impulse_range = impulse_high - impulse_low
        if impulse_range <= 0:
            return {"valid": False, "reason": "SIGNAL_IMPULSE_RANGE_INVALID"}
        if side == "LONG":
            retracement = (impulse_high - min(Decimal(str(row["low"])) for row in pullback)) / impulse_range
            direction_ok = Decimal(str(trigger["close"])) > Decimal(str(trigger["open"]))
        else:
            retracement = (max(Decimal(str(row["high"])) for row in pullback) - impulse_low) / impulse_range
            direction_ok = Decimal(str(trigger["close"])) < Decimal(str(trigger["open"]))
        if not Decimal("0.25") <= retracement <= Decimal("0.60"):
            return {"valid": False, "reason": "SIGNAL_PULLBACK_RETRACEMENT_OUTSIDE_25_60_PERCENT"}
        if not direction_ok:
            return {"valid": False, "reason": "SIGNAL_TRIGGER_DIRECTION_MISMATCH"}
        indicators = signal.get("indicators") or {}
        atr14 = Decimal(str(indicators.get("atr14")))
        vwap = Decimal(str(indicators.get("vwap")))
        tick = Decimal(str(signal.get("tick_size")))
        if not atr14.is_finite() or atr14 <= 0 or not tick.is_finite() or tick <= 0:
            return {"valid": False, "reason": "SIGNAL_ATR_OR_TICK_INVALID"}
        from services.strategy_engine import trigger_diagnostic
        trigger_check = trigger_diagnostic(side, trigger, previous, atr14, vwap)
        if not trigger_check.get("passed"):
            return {"valid": False, "reason": "SIGNAL_TRIGGER_CHECK_FAILED:" + ",".join(trigger_check.get("failed_checks", []))}
        reference = Decimal(str(signal.get("entry_reference")))
        proposed_stop = Decimal(str(signal.get("stop_loss")))
        trigger_close = Decimal(str(trigger["close"]))
        if reference != trigger_close:
            return {"valid": False, "reason": "SIGNAL_ENTRY_REFERENCE_NOT_TRIGGER_CLOSE"}
        pull_low = min(Decimal(str(row["low"])) for row in pullback)
        pull_high = max(Decimal(str(row["high"])) for row in pullback)
        raw_stop = (pull_low - Decimal("0.5")*atr14 if side == "LONG"
                    else pull_high + Decimal("0.5")*atr14)
        rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
        expected_stop = (raw_stop/tick).to_integral_value(rounding=rounding)*tick
        from services.paper_risk_config import MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT
        minimum_distance = max(atr14, reference*MINIMUM_STOP_DISTANCE_PCT/Decimal("100"))
        maximum_distance = reference*MAX_STOP_DISTANCE_PCT/Decimal("100")
        if minimum_distance > maximum_distance:
            return {"valid": False, "reason": "SIGNAL_STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM"}
        if abs(reference-expected_stop) < minimum_distance:
            min_stop = reference-minimum_distance if side == "LONG" else reference+minimum_distance
            expected_stop = (min_stop/tick).to_integral_value(rounding=rounding)*tick
        if abs(reference-expected_stop) > maximum_distance:
            return {"valid": False, "reason": "SIGNAL_STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM"}
        if proposed_stop != expected_stop:
            return {"valid": False, "reason": "SIGNAL_STRUCTURAL_STOP_MISMATCH"}
        return {"valid": True, "reason": None, "side": side,
            "impulse_bars": impulse_len, "pullback_bars": pullback_len,
            "retracement": str(retracement), "trigger_timestamp": expected_timestamp,
            "trigger_check": trigger_check, "structural_stop": str(expected_stop)}
    except (KeyError, InvalidOperation, TypeError, ValueError, OverflowError) as exc:
        return {"valid": False, "reason": str(exc) or "SIGNAL_SETUP_EVIDENCE_INVALID"}


def _validated_local_candle_evidence(symbol: str, expected_trigger_bar_timestamp, *, now=None, expected_signal=None) -> dict:
    """Verify the final trigger exclusively against completed canonical Candle Store rows."""
    from services.market_data import canonical_symbol
    from services.candle_store import read_bundle
    from core.time_utils import IST

    moment = now or datetime.now(timezone.utc)
    if not isinstance(symbol, str) or not symbol.strip():
        return {"valid": False, "reason": "CANDLE_EVIDENCE_SYMBOL_MISSING"}
    try:
        if isinstance(expected_trigger_bar_timestamp, bool):
            raise ValueError("boolean trigger timestamp")
        expected_decimal = Decimal(str(expected_trigger_bar_timestamp))
        if (not expected_decimal.is_finite()
                or expected_decimal != expected_decimal.to_integral_value()):
            raise ValueError("non-integer trigger timestamp")
        expected = int(expected_decimal)
    except (InvalidOperation, TypeError, ValueError, OverflowError):
        return {"valid": False, "reason": "TRIGGER_BAR_TIMESTAMP_MISSING"}
    if moment.tzinfo is None or moment.utcoffset() is None:
        return {"valid": False, "reason": "CANDLE_EVIDENCE_CLOCK_NOT_TIMEZONE_AWARE"}

    symbol = canonical_symbol(symbol)
    today = moment.astimezone(IST).date()
    bundle = read_bundle(
        symbol, now_epoch=moment.timestamp(), timeframes=(1, 5, 15),
    )
    if (
        bundle.get("store_status") != "RUNNING"
        or bundle.get("store_worker_alive") is not True
    ):
        return {"valid": False, "reason": "CANDLE_STORE_NOT_RUNNING"}
    if bundle.get("overflow_latched") is True:
        return {"valid": False, "reason": "CANDLE_STORE_PUBLICATION_OVERFLOW"}
    if bundle.get("store_last_error"):
        return {"valid": False, "reason": "CANDLE_STORE_WRITER_ERROR"}
    if int(bundle.get("store_queue_depth") or 0) > 1024:
        return {"valid": False, "reason": "CANDLE_STORE_BACKLOG_EXCESSIVE"}

    active_generation = int(bundle.get("active_feed_generation") or 0)
    if active_generation <= 0:
        return {"valid": False, "reason": "CANDLE_STORE_ACTIVE_FEED_GENERATION_UNAVAILABLE"}
    from services.fyers_data_socket import current_feed_generation
    current_generation = int(current_feed_generation() or 0)
    if current_generation <= 0 or active_generation != current_generation:
        return {"valid": False, "reason": "CANDLE_STORE_FEED_GENERATION_NOT_CURRENT",
                "store_feed_generation": active_generation,
                "active_socket_feed_generation": current_generation}

    # Reconcile the same eight per-symbol readiness stages used by Data Feed
    # Quality at the final authorization boundary. A scanner candidate must
    # not outlive its historical continuity, 20-session volume baseline,
    # session-volume provenance, or synchronized rolling-indicator evidence.
    try:
        from services.scanner_data_preparation import readiness_snapshot
        readiness = readiness_snapshot(
            [symbol], now_epoch=moment.timestamp(),
            active_feed_generation=active_generation,
        )
        readiness_row = (readiness.get("per_symbol") or {}).get(symbol) or {}
        stage_statuses = readiness_row.get("required_stage_statuses") or {}
    except Exception as exc:
        return {"valid": False,
                "reason": "FINAL_PER_SYMBOL_READINESS_UNAVAILABLE:" + type(exc).__name__}
    if readiness_row.get("status") != "READY" or not stage_statuses or any(
        status != "PASS" for status in stage_statuses.values()
    ):
        return {
            "valid": False,
            "reason": "FINAL_PER_SYMBOL_READINESS_NOT_READY",
            "readiness_status": readiness_row.get("status"),
            "readiness_reason": readiness_row.get("reason"),
            "required_stage_statuses": stage_statuses,
        }

    five_rows = list(bundle.get("5m") or [])
    today_five = [
        row for row in five_rows
        if datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date() == today
    ]
    if not today_five:
        return {"valid": False, "reason": "NO_CURRENT_SESSION_CANDLE_STORE_5M_CANDLE"}
    latest_five = max(today_five, key=lambda row: int(row["timestamp"]))
    if int(latest_five.get("timestamp", -1)) != expected:
        return {"valid": False, "reason": "SIGNAL_NOT_LATEST_COMPLETED_CANDLE_STORE_5M_BAR"}
    five_minute_age = moment.timestamp() - (expected + 300)
    if not 0 <= five_minute_age <= 360:
        return {"valid": False, "reason": "FINAL_5M_CANDLE_STALE_OR_NOT_YET_COMPLETE",
                "candle_age_seconds": round(five_minute_age, 3)}
    if (
        latest_five.get("source") != "LOCAL_1M_AGGREGATION"
        or latest_five.get("store_ingest_source") != "FYERS_SOCKET_CANDLE_BUILDER"
        or latest_five.get("complete") is not True
        or latest_five.get("constituent_count") != 5
        or latest_five.get("expected_constituent_count") != 5
        or latest_five.get("all_constituents_socket_observed") is not True
        or latest_five.get("volume_baseline_valid") is not True
        or latest_five.get("volume_integrity_invalidated") is True
        or int(latest_five.get("feed_generation") or 0) != active_generation
    ):
        return {"valid": False, "reason": "CANDLE_STORE_5M_PROVENANCE_VOLUME_OR_GENERATION_INVALID"}

    today_five = sorted(today_five, key=lambda row: int(row["timestamp"]))
    signal_setup = _validate_signal_setup_from_candles(
        expected_signal, today_five, expected, active_generation,
    )
    if not signal_setup.get("valid"):
        return {"valid": False, "reason": signal_setup.get("reason", "SIGNAL_SETUP_EVIDENCE_INVALID")}

    # The 5m trigger is not sufficient by itself: the active strategy also
    # consumes 15m trend confirmation. Recheck the exact latest completed
    # 15m Candle Store bar and its three committed 5m constituents at commit.
    # expected is the 5m trigger bar's start; its close is expected+300.
    # The 15m bar must itself have closed by that instant, so its start is
    # the latest 15m boundary no later than expected-600.
    expected_fifteen_stamp = ((expected - 600) // 900) * 900
    fifteen_rows = list(bundle.get("15m") or [])
    today_fifteen = [
        row for row in fifteen_rows
        if datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date() == today
    ]
    if not today_fifteen:
        return {"valid": False, "reason": "NO_CURRENT_SESSION_CANDLE_STORE_15M_CANDLE"}
    latest_fifteen = max(today_fifteen, key=lambda row: int(row["timestamp"]))
    if int(latest_fifteen.get("timestamp", -1)) != expected_fifteen_stamp:
        return {"valid": False, "reason": "LATEST_COMPLETED_15M_CANDLE_MISSING_OR_STALE"}
    fifteen_minute_age = moment.timestamp() - (expected_fifteen_stamp + 900)
    if not 0 <= fifteen_minute_age <= 1200:
        return {"valid": False, "reason": "FINAL_15M_CANDLE_STALE_OR_NOT_YET_COMPLETE",
                "candle_age_seconds": round(fifteen_minute_age, 3)}
    if (
        latest_fifteen.get("source") != "LOCAL_5M_AGGREGATION"
        or latest_fifteen.get("store_ingest_source") != "FYERS_SOCKET_CANDLE_BUILDER"
        or latest_fifteen.get("complete") is not True
        or latest_fifteen.get("constituent_count") != 3
        or latest_fifteen.get("expected_constituent_count") != 3
        or latest_fifteen.get("all_constituents_socket_observed") is not True
        or latest_fifteen.get("volume_baseline_valid") is not True
        or latest_fifteen.get("volume_integrity_invalidated") is True
        or int(latest_fifteen.get("feed_generation") or 0) != active_generation
    ):
        return {"valid": False, "reason": "CANDLE_STORE_15M_PROVENANCE_VOLUME_OR_GENERATION_INVALID"}

    fifteen_constituent_stamps = [expected_fifteen_stamp + offset * 300 for offset in range(3)]
    five_by_stamp = {int(row["timestamp"]): row for row in five_rows}
    fifteen_constituents = [five_by_stamp.get(stamp) for stamp in fifteen_constituent_stamps]
    if any(row is None for row in fifteen_constituents):
        return {"valid": False, "reason": "CANDLE_STORE_15M_5M_CONSTITUENTS_MISSING"}
    if any(
        row.get("complete") is not True
        or row.get("source") != "LOCAL_1M_AGGREGATION"
        or row.get("store_ingest_source") != "FYERS_SOCKET_CANDLE_BUILDER"
        or row.get("constituent_count") != 5
        or row.get("expected_constituent_count") != 5
        or row.get("all_constituents_socket_observed") is not True
        or row.get("volume_baseline_valid") is not True
        or row.get("volume_integrity_invalidated") is True
        or int(row.get("feed_generation") or 0) != active_generation
        for row in fifteen_constituents
    ):
        return {"valid": False, "reason": "CANDLE_STORE_15M_5M_CONSTITUENT_PROVENANCE_INVALID"}
    try:
        expected_fifteen_ohlcv = {
            "open": Decimal(str(fifteen_constituents[0]["open"])),
            "high": max(Decimal(str(row["high"])) for row in fifteen_constituents),
            "low": min(Decimal(str(row["low"])) for row in fifteen_constituents),
            "close": Decimal(str(fifteen_constituents[-1]["close"])),
            "volume": Decimal(sum(int(row["volume"]) for row in fifteen_constituents)),
        }
        stored_fifteen_ohlcv = {
            field: Decimal(str(latest_fifteen[field]))
            for field in ("open", "high", "low", "close", "volume")
        }
        if (not all(value.is_finite() for value in (*expected_fifteen_ohlcv.values(), *stored_fifteen_ohlcv.values()))
                or stored_fifteen_ohlcv != expected_fifteen_ohlcv):
            return {"valid": False, "reason": "CANDLE_STORE_15M_OHLCV_DOES_NOT_MATCH_5M_CONSTITUENTS"}
    except (KeyError, InvalidOperation, TypeError, ValueError, ArithmeticError, OverflowError):
        return {"valid": False, "reason": "CANDLE_STORE_15M_OHLCV_RECOMPUTE_INVALID"}

    # Recheck the rolling-indicator worker against the exact Candle Store
    # revisions used by this signal. A valid candle bundle alone does not prove
    # that EMA/ATR/VWAP/RVOL20/ADX14 were calculated from those same revisions.
    try:
        from services.rolling_indicators import get_indicator_snapshot
        rolling = get_indicator_snapshot(symbol)
    except Exception as exc:
        return {"valid": False, "reason": "ROLLING_INDICATOR_SNAPSHOT_UNAVAILABLE:" + type(exc).__name__}
    if not isinstance(rolling, dict) or rolling.get("status") != "READY":
        return {"valid": False, "reason": str((rolling or {}).get("readiness_reason") or "ROLLING_INDICATORS_NOT_READY")}
    if (rolling.get("indicator_source") != "CANDLE_STORE_COMPLETED_CANDLES"
            or int(rolling.get("feed_generation") or 0) != active_generation
            or int(rolling.get("indicator_source_feed_generation") or 0) != active_generation):
        return {"valid": False, "reason": "ROLLING_INDICATOR_FEED_GENERATION_OR_SOURCE_MISMATCH"}
    if (int(rolling.get("indicator_source_generation") or 0)
            != int(rolling.get("generation") or -1)):
        return {"valid": False, "reason": "ROLLING_INDICATOR_CANDLE_REVISION_NOT_PROCESSED"}
    if rolling.get("rolling_sync_status") != "SYNCED":
        return {"valid": False, "reason": "ROLLING_INDICATORS_NOT_SYNCHRONIZED_WITH_CANDLE_STORE"}
    indicator_timestamps = rolling.get("indicator_source_timestamps") or {}
    if (int(indicator_timestamps.get("5m") or 0) != expected
            or int(indicator_timestamps.get("15m") or 0) != expected_fifteen_stamp
            or int(rolling.get("latest_5m_timestamp") or 0) != expected
            or int(rolling.get("latest_15m_timestamp") or 0) != expected_fifteen_stamp):
        return {"valid": False, "reason": "ROLLING_INDICATOR_SOURCE_TIMESTAMPS_STALE"}
    signal_indicators = (expected_signal or {}).get("indicators") or {}
    try:
        current_adx = Decimal(str(rolling.get("adx14")))
    except (InvalidOperation, TypeError, ValueError):
        return {"valid": False, "reason": "ROLLING_ADX14_UNAVAILABLE"}
    if not current_adx.is_finite() or current_adx < Decimal("18"):
        return {"valid": False, "reason": "ADX_BELOW_18_AT_FINAL_PAPER_ENTRY"}
    for rolling_field, signal_field in (
        ("ema20", "ema20"), ("atr14", "atr14"), ("vwap", "vwap"),
        ("relative_volume20", "rvol_per_bar"), ("adx14", "adx15"),
    ):
        try:
            current_value = Decimal(str(rolling.get(rolling_field)))
            signal_value = Decimal(str(signal_indicators.get(signal_field)))
        except (InvalidOperation, TypeError, ValueError):
            return {"valid": False, "reason": "SIGNAL_ROLLING_INDICATOR_MISSING:" + signal_field}
        if (not current_value.is_finite() or not signal_value.is_finite()
                or current_value != signal_value):
            return {"valid": False, "reason": "SIGNAL_ROLLING_INDICATOR_MISMATCH:" + signal_field}

    one_rows = list(bundle.get("1m") or [])
    one_by_stamp = {int(row["timestamp"]): row for row in one_rows}
    constituents = [one_by_stamp.get(stamp) for stamp in range(expected, expected + 300, 60)]
    if any(row is None for row in constituents):
        return {"valid": False, "reason": "CANDLE_STORE_1M_CONSTITUENTS_MISSING"}
    if any(
        row.get("complete") is not True
        or row.get("source") != "FYERS_SOCKET_1M"
        or row.get("store_ingest_source") != "FYERS_SOCKET_CANDLE_BUILDER"
        or int(row.get("feed_generation") or 0) != active_generation
        for row in constituents
    ):
        return {"valid": False, "reason": "CANDLE_STORE_1M_CONSTITUENT_INCOMPLETE_OR_NONLIVE"}
    if any(
        row.get("volume_integrity_invalidated") is True
        or row.get("volume_baseline_valid") is not True
        for row in constituents
    ):
        return {"valid": False, "reason": "CANDLE_STORE_1M_VOLUME_INTEGRITY_INVALID"}
    try:
        # The builder derives 5m OHLC from the five 1m rows, but equity 5m
        # volume is independently verified from FYERS cumulative-volume evidence.
        # Therefore reconcile OHLC exactly here and validate volume provenance separately.
        one_minute_ohlcv = {
            "open": Decimal(str(constituents[0]["open"])),
            "high": max(Decimal(str(row["high"])) for row in constituents),
            "low": min(Decimal(str(row["low"])) for row in constituents),
            "close": Decimal(str(constituents[-1]["close"])),
        }
        five_minute_ohlcv = {
            field: Decimal(str(latest_five[field]))
            for field in ("open", "high", "low", "close")
        }
        if any(not value.is_finite() for value in (*one_minute_ohlcv.values(), *five_minute_ohlcv.values())):
            raise InvalidOperation()
    except (KeyError, InvalidOperation, TypeError, ValueError):
        return {"valid": False, "reason": "CANDLE_STORE_1M_TO_5M_OHLCV_RECOMPUTE_INVALID"}
    if five_minute_ohlcv != one_minute_ohlcv:
        return {"valid": False, "reason": "CANDLE_STORE_5M_OHLCV_DOES_NOT_MATCH_1M_CONSTITUENTS"}
    try:
        trigger_bar_volume = Decimal(str(latest_five.get("volume")))
        if not trigger_bar_volume.is_finite() or trigger_bar_volume <= 0:
            raise ValueError("trigger bar volume must be positive and finite")
    except (InvalidOperation, TypeError, ValueError):
        return {"valid": False, "reason": "CANDLE_STORE_TRIGGER_BAR_VOLUME_INVALID"}

    return {
        "valid": True, "reason": None, "symbol": symbol,
        "trigger_bar_timestamp": expected,
        "active_feed_generation": active_generation,
        "trigger_bar_source": latest_five.get("source"),
        "trigger_bar_store_source": latest_five.get("store_ingest_source"),
        "trigger_bar_constituents": 5,
        "trigger_bar_volume": str(trigger_bar_volume),
        "latest_15m_timestamp": int(latest_fifteen["timestamp"]),
        "15m_constituent_timestamps": fifteen_constituent_stamps,
        "rolling_indicator_generation": int(rolling.get("generation") or 0),
        "rolling_indicator_source_timestamps": indicator_timestamps,
        "candle_source": "CANONICAL_CANDLE_STORE",
        "timeframe": "5m",
        "store_revision": bundle.get("store_revision"),
        "signal_setup": signal_setup,
        "recomputed_5m_ohlcv": {key: str(value) for key, value in one_minute_ohlcv.items()},
    }

def authorize_paper_entry(*, quote:dict, strategy_health:str|None=None,
                          risk_model_status:str="INSUFFICIENT_DATA",
                          phase:str="PHASE_1_VALIDATION",
                          instrument_valid:bool=False,
                          candles_complete:bool=False,
                          expected_trigger_bar_timestamp=None, expected_signal=None,
                          now:datetime|None=None,
                          entry_kind:str="STRATEGY",candles_required:bool=True,automatic_paper_mode:bool=False) -> dict:
    """Return explicit, auditable gate decisions for a proposed paper entry."""
    if entry_kind not in {"STRATEGY","MANUAL"}:raise ValueError("entry_kind must be STRATEGY or MANUAL")
    health_decision=None
    if entry_kind=="STRATEGY" and strategy_health is None and not automatic_paper_mode:
        from monitoring.runtime import current_strategy_health
        health_decision=current_strategy_health()
        strategy_health=health_decision["strategy_health"]
    # A status label alone is not authorization: the detector must explicitly
    # allow entries after meeting its minimum sample and telemetry requirements.
    health_entries_allowed=(automatic_paper_mode or entry_kind=="MANUAL" or bool(health_decision and health_decision.get("entries_allowed")))
    if entry_kind=="MANUAL":strategy_health="MANUAL_OPERATOR_ENTRY"
    from services.market_data import canonical_symbol
    quote_symbol=quote.get("symbol")
    quote_source = quote.get("source")
    quote_upstream = quote.get("upstream_source")
    source_valid = bool(
        (
            quote_source in {"FYERS", "FYERS_DATA_SOCKET"}
            or (
                quote_source == "FYERS_QUOTE_SNAPSHOT_STORE"
                and quote_upstream in {"FYERS_DATA_SOCKET", "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT"}
            )
        )
        and isinstance(quote_symbol, str)
        and quote.get("fyers_symbol") == canonical_symbol(quote_symbol)
    )
    age=quote.get("last_trade_age_seconds",quote.get("quote_age_seconds"))
    spread=quote.get("spread_pct")
    candle_evidence = (
        _validated_local_candle_evidence(
            quote_symbol, expected_trigger_bar_timestamp, now=now,
            expected_signal=expected_signal,
        )
        if candles_required else {"valid": True, "reason": None, "status": "NOT_REQUIRED"}
    )
    actual_candles_complete = candle_evidence.get("valid") is True

    # Parse quote fields once. Both the quality report and final automatic-paper
    # quote gate consume these same normalized values, avoiding divergent checks.
    age_value = None
    try:
        parsed_age = Decimal(str(age))
        if parsed_age.is_finite():
            age_value = parsed_age
    except Exception:
        pass
    spread_value = None
    try:
        parsed_spread = Decimal(str(spread))
        if parsed_spread.is_finite() and parsed_spread >= 0:
            spread_value = parsed_spread
    except Exception:
        pass
    spread_valid = spread_value is not None
    volume_valid = False
    try:
        parsed_volume = Decimal(str(quote.get("volume") or 0))
        volume_valid = parsed_volume.is_finite() and parsed_volume > 0
    except Exception:
        pass
    bid_ask_valid = False
    try:
        bid_value = Decimal(str(quote.get("bid")))
        ask_value = Decimal(str(quote.get("ask")))
        bid_ask_valid = (
            bid_value.is_finite() and ask_value.is_finite()
            and bid_value > 0 and ask_value >= bid_value
        )
    except Exception:
        pass
    quote_age_ok = age_value is not None and Decimal(0) <= age_value <= Decimal(15)
    quality=assess_quality(
        age_seconds=age_value,max_age_seconds=15,
        timestamp_consistent=age_value is not None and age_value >= 0,
        spread_valid=spread_valid,
        volume_valid=volume_valid,
        instrument_valid=instrument_valid,candles_complete=actual_candles_complete,candles_required=candles_required)
    # Automatic paper mode remains an experiment (no calibration/release
    # approval), but it must pass the same per-candidate feed-quality gate.
    if automatic_paper_mode:
        quote_ok = bool(source_valid and quote.get("quote_valid") and quote_age_ok
                        and spread_valid and volume_valid and bid_ask_valid)
        with connect() as db:
            frozen = entries_blocked(db)
        # Automatic paper execution skips production release/calibration approval,
        # but it must not skip final time, exchange-calendar or journal-integrity
        # checks. Re-evaluate these at authorization time, after scanner work.
        from services.market_session import market_session_status
        from services.clock_health import get_clock_health
        from core.journal import verify_chain
        clock = get_clock_health()
        session = market_session_status(
            now or datetime.now(timezone.utc), clock_report=clock,
        )
        journal = verify_chain()
        clock_ok = clock.get("status") == "VALID"
        session_ok = bool(
            session.get("calendar_verified") and session.get("is_trading_day")
            and session.get("market_open") and session.get("entry_window_allowed_by_clock")
        )
        journal_ok = journal.get("valid") is True
        gates = {
            "paper_mode": {"passed": True, "status": "PAPER_ONLY"},
            "valid_fyers_quote": {"passed": quote_ok, "status": "VALID" if quote_ok else "INVALID"},
            "data_quality": {"status":quality["status"],"passed":quality["status"]=="VALID",
                             "reasons":quality.get("reasons",[])},
            "symbol_candles": {"passed": actual_candles_complete,
                               "status": "VALID" if actual_candles_complete else "INVALID",
                               "evidence": candle_evidence},
            "instrument": {"passed": bool(instrument_valid), "status": "VALID" if instrument_valid else "INVALID"},
            "kill_switch": {"passed": not frozen, "status": "CLEAR" if not frozen else "BLOCKED"},
            "exchange_session": {
                "passed": session_ok, "status": session.get("status"),
                "session_date": session.get("session_date"),
                "reason": None if session_ok else session.get("reason", "ENTRY_WINDOW_OR_CALENDAR_NOT_VALID"),
            },
            "clock_sync": {
                "passed": clock_ok, "status": clock.get("status"),
                "reason": None if clock_ok else clock.get("reason", "DUAL_NTP_SYNC_NOT_VERIFIED"),
            },
            "journal_integrity": {
                "passed": journal_ok, "status": "VALID" if journal_ok else "INVALID",
                "reason": None if journal_ok else journal.get("reason", "JOURNAL_CHAIN_INVALID"),
            },
        }
        failures = [name for name, gate in gates.items() if not gate["passed"]]
        return {"authorized": not failures,
                "status": "AUTOMATIC_PAPER_EXPERIMENT" if not failures else "BLOCKED",
                "gates": gates, "failed_gates": failures,
                "risk_cap_pct": str(RISK_PER_TRADE_PCT) if not failures else "0",
                "max_positions": MAX_OPEN_POSITIONS if not failures else 0,
                "mode": "AUTOMATIC_PAPER_EXPERIMENT" if not failures else "BLOCKED",
                "live_orders_enabled": False, "broker_data_access": "FYERS_READ_ONLY",
                "entry_kind": entry_kind}
    with connect() as db:
        frozen=entries_blocked(db)
        # Signed evidence is checked on every final authorization attempt.
        # It is necessary but not sufficient: the portfolio FHS engine and
        # independent release path are not yet connected.
        if automatic_paper_mode:
            calibration_evidence = {"valid": False, "status": "BYPASSED_FOR_AUTOMATIC_PAPER_MODE",
                "reason": "Personal-use experiment; not a calibrated production release."}
            paper_release = {"valid": False, "status": "BYPASSED_FOR_AUTOMATIC_PAPER_MODE",
                "reason": "Personal-use experiment; not a production release."}
        else:
            from risk.calibration_registry import get_active_evidence
            evidence_root = Path(os.getenv("RISK_CALIBRATION_EVIDENCE_ROOT", "data/risk_evidence"))
            calibration_evidence = get_active_evidence(
                db, evidence_root=evidence_root if evidence_root.is_dir() else None
            )
            from release.paper_release_registry import get_active_paper_release
            paper_release_root = Path(os.getenv("PAPER_RELEASE_EVIDENCE_ROOT", "data/paper_release_evidence"))
            paper_release = get_active_paper_release(
                db,
                evidence_root=paper_release_root if paper_release_root.is_dir() else None,
                calibration_evidence=calibration_evidence,
            )
    # Recheck the exchange calendar and entry window at the final authorization
    # point: a scan can finish after its original entry window has closed.
    from services.market_session import market_session_status
    from services.clock_health import get_clock_health
    from core.journal import verify_chain
    clock=get_clock_health()
    session=market_session_status(now or datetime.now(timezone.utc),clock_report=clock)
    journal=verify_chain()
    journal_ok=journal.get("valid") is True
    clock_ok=clock.get("status")=="VALID"
    session_ok=bool(session.get("calendar_verified") and session.get("is_trading_day")
                    and session.get("entry_window_allowed_by_clock"))
    bid_depth=quote.get("bid_depth_qty")
    ask_depth=quote.get("ask_depth_qty")
    bid_top=quote.get("bid_top_qty");ask_top=quote.get("ask_top_qty")
    depth_valid=(quote.get("depth_valid") is True and quote.get("depth_source")=="FYERS_DEPTH"
                 and isinstance(bid_depth,int) and not isinstance(bid_depth,bool) and bid_depth>0
                 and isinstance(ask_depth,int) and not isinstance(ask_depth,bool) and ask_depth>0
                 and isinstance(bid_top,int) and not isinstance(bid_top,bool) and bid_top>0
                 and isinstance(ask_top,int) and not isinstance(ask_top,bool) and ask_top>0)
    # A status string supplied by a caller is not calibration evidence. Until
    # the licensed 1,600-session FHS / independently reviewed Phase-1 fallback
    # evidence is wired to a trusted registry, risk remains INSUFFICIENT_DATA.
    portfolio_risk_assessment = calibration_evidence.get("portfolio_risk_assessment") or {}
    portfolio_risk_passed = (
        calibration_evidence.get("valid") is True
        and portfolio_risk_assessment.get("passed") is True
        and portfolio_risk_assessment.get("new_entries_allowed") is False
    )
    paper_release_passed = paper_release.get("valid") is True
    risk_model_passed = automatic_paper_mode or (portfolio_risk_passed and paper_release_passed)
    verified_risk_status = "AUTOMATIC_PAPER_NOT_CALIBRATED" if automatic_paper_mode else ("VALID" if risk_model_passed else (
        "REQUIRES_REVIEW" if portfolio_risk_passed else "INSUFFICIENT_DATA"
    ))
    risk_status_reason = (
        "AUTOMATIC_PAPER_NOT_CALIBRATED" if automatic_paper_mode else (None if risk_model_passed else
        ("INDEPENDENT_PAPER_RELEASE_APPROVAL_REQUIRED" if portfolio_risk_passed
         else ("RISK_MODEL_STATUS_NOT_BACKED_BY_VERIFIED_CALIBRATION"
               if risk_model_status == "VALID" else "NO_VERIFIED_FHS_OR_PHASE_1_FALLBACK")))
    )
    gates={
        "market_data_source":{"status":"FYERS_READ_ONLY" if source_valid else "UNTRUSTED_OR_MISSING_SOURCE",
            "passed":source_valid,"reason":None if source_valid else "Entries require a quote from the authenticated FYERS read-only adapter for the same instrument."},
        "execution_depth":{"status":"VALID" if depth_valid else "NO_VERIFIED_L2_DEPTH",
            "passed":depth_valid,"reason":None if depth_valid else "Conservative paper fills require observed bid/ask depth; top-of-book alone is insufficient."},
        "data_quality":{"status":quality["status"],"passed":quality["status"]=="VALID","reasons":quality.get("reasons",[])},
        "candle_evidence":{"status":"VALID" if actual_candles_complete else "INVALID",
            "passed":actual_candles_complete,"evidence":candle_evidence,
            "reason":candle_evidence.get("reason")},
        "kill_switch":{"status":"BLOCKED" if frozen else "CLEAR","passed":not frozen},
        "strategy_health":{"status":"AUTOMATIC_PAPER_MODE" if automatic_paper_mode else strategy_health,"passed":automatic_paper_mode or (entry_kind=="MANUAL" and health_entries_allowed) or (strategy_health=="HEALTHY" and health_entries_allowed),
            "reason":None if strategy_health=="HEALTHY" and health_entries_allowed else
                (health_decision or {}).get("reason","NO_VERIFIED_HEALTH_AUTHORIZATION")},
        "calibration_evidence":{"status":calibration_evidence.get("status", "INSUFFICIENT_DATA"),
            "passed":automatic_paper_mode or calibration_evidence.get("valid") is True,
            "evidence_id":calibration_evidence.get("evidence_id"),
            "evidence_hash":calibration_evidence.get("evidence_hash"),
            "reviewer_id":calibration_evidence.get("reviewer_id"),
            "reason":calibration_evidence.get("reason")},
        "portfolio_risk_engine":{"status":portfolio_risk_assessment.get("status", "INSUFFICIENT_DATA"),
            "passed":automatic_paper_mode or portfolio_risk_passed,
            "assessment":portfolio_risk_assessment or None,
            "reason":None if portfolio_risk_passed else "FHS_METRICS_OR_SIGNED_EVIDENCE_NOT_AVAILABLE"},
        "paper_release_approval":{"status":paper_release.get("status", "NOT_APPROVED"),
            "passed":automatic_paper_mode or paper_release_passed,
            "release_id":paper_release.get("release_id"),
            "reviewer_id":paper_release.get("reviewer_id"),
            "reason":paper_release.get("reason")},
        "risk_model":{"status":verified_risk_status,
            "caller_reported_status":risk_model_status,
            "passed":risk_model_passed,"exposure_increase_allowed":False,
            "reason":risk_status_reason},
        "exchange_session":{"status":session.get("status"),"session_date":session.get("session_date"),"passed":session_ok,
            "reason":None if session_ok else session.get("reason","ENTRY_WINDOW_OR_CALENDAR_NOT_VALID")},
        "clock_sync":{"status":clock.get("status"),"passed":clock_ok,
            "reason":None if clock_ok else clock.get("reason","DUAL_NTP_SYNC_NOT_VERIFIED")},
        "journal_integrity":{"status":"VALID" if journal_ok else "INVALID","passed":journal_ok,
            "reason":None if journal_ok else journal.get("reason","JOURNAL_CHAIN_INVALID")},
        "operating_phase":{"status":phase,"passed":phase=="PHASE_1_VALIDATION"},
        "automatic_paper_mode":{"status":"ENABLED" if automatic_paper_mode else "DISABLED","passed":automatic_paper_mode,"reason":"Automatic paper execution is enabled; this remains an uncalibrated research experiment, not a production-readiness approval." if automatic_paper_mode else "AUTOMATIC_PAPER_MODE_NOT_ENABLED"},
    }
    failures=[name for name,gate in gates.items() if not gate["passed"]]
    return {"authorized":not failures,"status":("AUTOMATIC_PAPER_EXPERIMENT" if automatic_paper_mode else "AUTHORIZED_PHASE_1_PAPER") if not failures else "BLOCKED",
        "gates":gates,"failed_gates":failures,"clock_health":clock,
        "risk_cap_pct":str(RISK_PER_TRADE_PCT) if not failures else "0",
        "max_positions":MAX_OPEN_POSITIONS if not failures else 0,
        "mode":"AUTOMATIC_PAPER_EXPERIMENT" if automatic_paper_mode and not failures else "GOVERNED_PAPER",
        "live_orders_enabled":False,"broker_data_access":"FYERS_READ_ONLY","entry_kind":entry_kind}
