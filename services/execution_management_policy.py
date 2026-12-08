"""Shared protective-stop and exit-trigger policy for execution adapters."""
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING

from services.strategy_engine import target_stop_r


def executable_net_peak_r(side, entry, mark, one_r, quantity, *, fee_rate="0.0005", fixed_cost="40"):
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    e, m, r = Decimal(str(entry)), Decimal(str(mark)), Decimal(str(one_r))
    qty = int(quantity)
    fee, fixed = Decimal(str(fee_rate)), Decimal(str(fixed_cost))
    if not all(x.is_finite() for x in (e, m, r, fee, fixed)) or min(e, m, r, fee) < 0 or r <= 0 or qty <= 0 or fixed < 0:
        raise ValueError("invalid executable peak inputs")
    gross = m - e if side == "LONG" else e - m
    friction = (e + m) * fee + fixed / Decimal(qty)
    return max(Decimal(0), (gross - friction) / r), friction


def round_protective_stop(price, tick_size, side):
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    value, tick = Decimal(str(price)), Decimal(str(tick_size))
    if not value.is_finite() or not tick.is_finite() or tick <= 0:
        raise ValueError("price and tick_size must be finite; tick_size must be positive")
    rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
    return (value / tick).to_integral_value(rounding=rounding) * tick


def fixed_percentage_stop(entry, tick_size, side, stop_pct="2.0"):
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    e, pct = Decimal(str(entry)), Decimal(str(stop_pct))
    if not e.is_finite() or e <= 0 or not pct.is_finite() or not Decimal(0) < pct < Decimal(100):
        raise ValueError("entry and stop percentage must be finite and positive")
    raw = e * (Decimal(1) - pct / 100 if side == "LONG" else Decimal(1) + pct / 100)
    if tick_size is None:
        return raw
    tick = Decimal(str(tick_size))
    if not tick.is_finite() or tick <= 0:
        raise ValueError("tick_size must be finite and positive")
    rounding = ROUND_CEILING if side == "LONG" else ROUND_FLOOR
    return (raw / tick).to_integral_value(rounding=rounding) * tick


def evaluate_protective_management(
    *, side, entry, initial_stop, current_stop, mark, quantity, tick_size,
    prior_peak_r="0", minimum_improvement_r="0.25",
    minimum_improvement_abs="0.15", hard_stop_pct="2.0",
):
    """Calculate peak, cost-aware trailing stop and stop-trigger decisions."""
    e, initial = Decimal(str(entry)), Decimal(str(initial_stop))
    stop, executable_mark = Decimal(str(current_stop)), Decimal(str(mark))
    one_r = abs(e - initial)
    if one_r <= 0:
        raise ValueError("INITIAL_R_DISTANCE_INVALID")
    net_peak, friction = executable_net_peak_r(side, e, executable_mark, one_r, quantity)
    peak = max(Decimal(str(prior_peak_r or "0")), net_peak)
    trailing = target_stop_r(peak, e, one_r, side, friction_per_share=friction)
    candidate = round_protective_stop(trailing["stop_price"], tick_size, side) if trailing and tick_size else stop
    hard_stop = fixed_percentage_stop(e, tick_size, side, hard_stop_pct)
    candidate = max(candidate, hard_stop) if side == "LONG" else min(candidate, hard_stop)
    improves = candidate > stop if side == "LONG" else candidate < stop
    stop_hit = executable_mark <= stop if side == "LONG" else executable_mark >= stop
    tightened_stop_hit = (executable_mark <= candidate if side == "LONG" else executable_mark >= candidate) if improves else False
    improvement = candidate - stop if side == "LONG" else stop - candidate
    minimum_step = max(one_r * Decimal(str(minimum_improvement_r)), Decimal(str(minimum_improvement_abs)))
    return {
        "one_r": one_r, "net_peak_r": net_peak, "peak_r": peak,
        "friction_per_share": friction, "candidate_stop": candidate,
        "improves": improves, "improvement": improvement,
        "minimum_step": minimum_step, "stop_hit": stop_hit,
        "tightened_stop_hit": tightened_stop_hit,
        "trailing_stop": trailing,
    }
