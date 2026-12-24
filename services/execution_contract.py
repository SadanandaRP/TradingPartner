"""Shared executable order terms for paper and future live adapters.

This module contains deterministic price/stop/target construction only.
It never submits orders. Both execution adapters must consume this contract;
broker-specific fills, partial fills and reconciliation remain adapter duties.
"""
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING

from services.strategy_engine import round_target_to_tick
from services.paper_risk_config import MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT


def _positive(value, name):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"{name}_INVALID") from exc
    if not result.is_finite() or result <= 0:
        raise ValueError(f"{name}_MUST_BE_POSITIVE")
    return result


def build_executable_order_terms(signal: dict, quote: dict) -> dict:
    """Build the same executable entry, initial stop and target for any adapter.

    LONG enters at ask; SHORT enters at bid. The initial stop remains the
    strategy's stop price. Target distance is preserved in R from the signal
    reference and re-anchored to the executable entry. No broker call occurs.
    """
    if not isinstance(signal, dict) or not isinstance(quote, dict):
        raise ValueError("SIGNAL_AND_QUOTE_DICTIONARIES_REQUIRED")
    side = signal.get("side")
    if side not in {"LONG", "SHORT"}:
        raise ValueError("INVALID_ORDER_SIDE")
    if quote.get("quote_valid") is not True or quote.get("quote_fresh") is not True:
        raise ValueError("FRESH_VALID_TWO_SIDED_QUOTE_REQUIRED")
    bid = _positive(quote.get("bid"), "BID")
    ask = _positive(quote.get("ask"), "ASK")
    if bid > ask:
        raise ValueError("CROSSED_QUOTE")
    entry = ask if side == "LONG" else bid
    reference = _positive(signal.get("entry_reference"), "ENTRY_REFERENCE")
    stop = _positive(signal.get("stop_loss"), "STOP_LOSS")
    one_r = _positive(signal.get("one_r"), "ONE_R")
    tick = _positive(signal.get("tick_size"), "TICK_SIZE")
    if (side == "LONG" and not stop < reference) or (side == "SHORT" and not stop > reference):
        raise ValueError("INITIAL_STOP_ON_WRONG_SIDE")
    if one_r != abs(reference - stop):
        raise ValueError("SIGNAL_ONE_R_DOES_NOT_MATCH_INITIAL_STOP")
    target_reference = _positive(signal.get("target_price"), "TARGET_PRICE")
    if ((side == "LONG" and target_reference <= reference)
            or (side == "SHORT" and target_reference >= reference)):
        raise ValueError("SIGNAL_TARGET_ON_WRONG_SIDE_OF_ENTRY_REFERENCE")
    target_r = abs(target_reference - reference) / one_r
    if target_r < Decimal("2"):
        raise ValueError("SIGNAL_TARGET_BELOW_MINIMUM_2R")
    if target_r <= 0:
        raise ValueError("TARGET_R_MUST_BE_POSITIVE")
    constraints = signal.get("runway_constraints")
    if not isinstance(constraints, dict):
        raise ValueError("EXECUTABLE_RUNWAY_CONSTRAINTS_MISSING")
    atr14 = _positive(constraints.get("atr14"), "ATR14")
    actual_one_r = abs(entry - stop)
    if actual_one_r <= 0:
        raise ValueError("EXECUTABLE_STOP_DISTANCE_INVALID")
    minimum_executable_distance = max(atr14, entry * MINIMUM_STOP_DISTANCE_PCT / Decimal("100"))
    maximum_executable_distance = entry * MAX_STOP_DISTANCE_PCT / Decimal("100")
    if actual_one_r < minimum_executable_distance:
        raise ValueError("EXECUTABLE_STOP_DISTANCE_BELOW_ATR_OR_0_45_PERCENT_FLOOR")
    if actual_one_r > maximum_executable_distance:
        raise ValueError("EXECUTABLE_STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM")
    raw_target = entry + actual_one_r * target_r if side == "LONG" else entry - actual_one_r * target_r
    target = round_target_to_tick(raw_target, tick, side)
    if abs(target - entry) / actual_one_r < Decimal("2"):
        raise ValueError("EXECUTABLE_TARGET_ROUNDING_COMPRESSES_BELOW_2R")
    adr_abs = _positive(constraints.get("adr_abs"), "ADR_ABS")
    day_open = _positive(constraints.get("day_open"), "DAY_OPEN")
    session_high = _positive(constraints.get("session_high"), "SESSION_HIGH")
    session_low = _positive(constraints.get("session_low"), "SESSION_LOW")
    if session_high < session_low:
        raise ValueError("EXECUTABLE_SESSION_RANGE_INVALID")
    pullback_low = _positive(constraints.get("pullback_low"), "PULLBACK_LOW")
    pullback_high = _positive(constraints.get("pullback_high"), "PULLBACK_HIGH")
    raw_stop = (pullback_low - Decimal("0.5") * atr14 if side == "LONG"
                else pullback_high + Decimal("0.5") * atr14)
    stop_rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
    expected_stop = (raw_stop / tick).to_integral_value(rounding=stop_rounding) * tick
    from services.paper_risk_config import MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT
    minimum_reference_distance = max(atr14, reference * MINIMUM_STOP_DISTANCE_PCT / Decimal("100"))
    maximum_reference_distance = reference * MAX_STOP_DISTANCE_PCT / Decimal("100")
    if minimum_reference_distance > maximum_reference_distance:
        raise ValueError("EXECUTABLE_STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM")
    if abs(reference - expected_stop) < minimum_reference_distance:
        min_stop = reference - minimum_reference_distance if side == "LONG" else reference + minimum_reference_distance
        rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
        expected_stop = (min_stop / tick).to_integral_value(rounding=rounding) * tick
    if abs(reference - expected_stop) > maximum_reference_distance:
        raise ValueError("EXECUTABLE_STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM")
    if stop != expected_stop:
        raise ValueError("EXECUTABLE_STRUCTURAL_STOP_MISMATCH")
    obstacles = [_positive(value, "OBSTACLE") for value in constraints.get("obstacles", [])]
    executable_session_high = max(session_high, entry)
    executable_session_low = min(session_low, entry)
    session_range_consumed = executable_session_high - executable_session_low
    adr_remaining = max(Decimal("0"), Decimal("0.85") * adr_abs - session_range_consumed)
    spread_pct = (ask - bid) / ((ask + bid) / Decimal("2")) * Decimal("100")
    obstacle_buffer = max(tick, entry * spread_pct / Decimal("100"))
    forward = ([max(Decimal("0"), level - entry - obstacle_buffer) for level in obstacles if level > entry]
               if side == "LONG" else
               [max(Decimal("0"), entry - level - obstacle_buffer) for level in obstacles if level < entry])
    executable_runway = min(min(forward), adr_remaining) if forward else adr_remaining
    if executable_runway < Decimal("2") * actual_one_r:
        raise ValueError("EXECUTABLE_MINIMUM_2R_RUNWAY_NOT_AVAILABLE")
    if abs(target - entry) > executable_runway:
        raise ValueError("EXECUTABLE_TARGET_EXCEEDS_OBSTACLE_OR_ADR_BOUNDARY")
    if (side == "LONG" and not stop < entry < target) or (side == "SHORT" and not target < entry < stop):
        raise ValueError("EXECUTABLE_ORDER_LEVELS_INVALID")
    return {
        "side": side,
        "entry_price": str(entry),
        "stop_loss": str(stop),
        "target_price": str(target),
        "one_r": str(actual_one_r),
        "target_r": str(target_r),
        "executable_available_runway": str(executable_runway),
        "executable_available_runway_r": str(executable_runway / actual_one_r),
        "tick_size": str(tick),
        "quote_source": quote.get("source"),
        "contract_version": "1",
    }
