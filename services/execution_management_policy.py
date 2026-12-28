"""Shared protective-stop and exit-trigger policy for execution adapters."""
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING

from services.strategy_engine import target_stop_r
from services.trading_costs import round_trip_cost_per_share
from services.paper_risk_config import PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER


def executable_net_peak_r(side, entry, mark, one_r, quantity):
    """Measure net peak R using the same itemised charges as the paper ledger."""
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    e, m, r = Decimal(str(entry)), Decimal(str(mark)), Decimal(str(one_r))
    if not all(x.is_finite() for x in (e, m, r)) or min(e, m, r) <= 0:
        raise ValueError("invalid executable peak inputs")
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
        raise ValueError("quantity must be a positive integer")
    gross_per_share = m - e if side == "LONG" else e - m
    friction = round_trip_cost_per_share(
        entry_price=e, exit_price=m, quantity=quantity, side=side
    )
    return max(Decimal(0), (gross_per_share - friction) / r), friction

def round_protective_stop(price, tick_size, side):
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    value, tick = Decimal(str(price)), Decimal(str(tick_size))
    if not value.is_finite() or value <= 0 or not tick.is_finite() or tick <= 0:
        raise ValueError("price and tick_size must be finite and positive")
    rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
    return (value / tick).to_integral_value(rounding=rounding) * tick


def fixed_percentage_stop(entry, tick_size, side, stop_pct):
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
    minimum_improvement_abs="0.15", hard_stop_pct=None, spread_pct=None,
):
    """Calculate peak, cost-aware trailing stop and stop-trigger decisions."""
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    e, initial = Decimal(str(entry)), Decimal(str(initial_stop))
    stop, executable_mark = Decimal(str(current_stop)), Decimal(str(mark))
    if not all(value.is_finite() and value > 0 for value in (e, initial, stop, executable_mark)):
        raise ValueError("PROTECTIVE_MANAGEMENT_PRICES_MUST_BE_FINITE_AND_POSITIVE")
    if (side == "LONG" and initial >= e) or (side == "SHORT" and initial <= e):
        raise ValueError("INITIAL_STOP_ON_WRONG_SIDE_OF_ENTRY")
    one_r = abs(e - initial)
    if one_r <= 0:
        raise ValueError("INITIAL_R_DISTANCE_INVALID")
    net_peak, mark_friction = executable_net_peak_r(side, e, executable_mark, one_r, quantity)
    peak = max(Decimal(str(prior_peak_r or "0")), net_peak)

    # Stop economics include itemised charges plus the same adverse stop-market
    # allowance used by candidate sizing and final account-risk checks.
    if spread_pct is None:
        raise ValueError("PROTECTIVE_STOP_REQUIRES_OBSERVED_SPREAD")
    observed_spread=Decimal(str(spread_pct))
    if not observed_spread.is_finite() or observed_spread<0:
        raise ValueError("PROTECTIVE_STOP_OBSERVED_SPREAD_INVALID")
    # The management mark is already the executable L1 bid (LONG) or ask
    # (SHORT). Do not add another half-spread to it. AUTO_STOP fills apply
    # this same additional adverse slippage allowance in paper_broker.close_position.
    stop_half_spread=Decimal("0")
    stop_extra_slippage=(
        e*observed_spread/Decimal("100")*PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER
    )
    stop_execution_friction=stop_extra_slippage
    trailing = target_stop_r(peak, e, one_r, side, friction_per_share=stop_execution_friction)
    stop_friction = stop_execution_friction
    candidate = stop
    if trailing:
        for _ in range(8):
            candidate = round_protective_stop(trailing["stop_price"], tick_size, side) if tick_size else trailing["stop_price"]
            stop_friction = round_trip_cost_per_share(
                entry_price=e, exit_price=candidate, quantity=int(quantity), side=side
            ) + stop_execution_friction
            revised = target_stop_r(peak, e, one_r, side, friction_per_share=stop_friction)
            if revised["stop_price"] == trailing["stop_price"]:
                trailing = revised
                break
            trailing = revised
        candidate = round_protective_stop(trailing["stop_price"], tick_size, side) if tick_size else trailing["stop_price"]
        # Recalculate once at the final tick-aligned stop so the reported
        # friction corresponds to the executable protective level.
        stop_friction = round_trip_cost_per_share(
            entry_price=e, exit_price=candidate, quantity=int(quantity), side=side
        ) + stop_execution_friction
    # The strategy's structural stop remains authoritative. A fixed percentage
    # stop is available only when an explicit policy caller requests one.
    if hard_stop_pct is not None:
        hard_stop = fixed_percentage_stop(e, tick_size, side, hard_stop_pct)
        candidate = max(candidate, hard_stop) if side == "LONG" else min(candidate, hard_stop)
    stop_friction = round_trip_cost_per_share(
        entry_price=e, exit_price=candidate, quantity=int(quantity), side=side
    ) + stop_execution_friction
    improves = candidate > stop if side == "LONG" else candidate < stop
    stop_hit = executable_mark <= stop if side == "LONG" else executable_mark >= stop
    tightened_stop_hit = (executable_mark <= candidate if side == "LONG" else executable_mark >= candidate) if improves else False
    improvement = candidate - stop if side == "LONG" else stop - candidate
    minimum_step = max(one_r * Decimal(str(minimum_improvement_r)), Decimal(str(minimum_improvement_abs)))
    return {
        "one_r": one_r, "net_peak_r": net_peak, "peak_r": peak,
        "friction_per_share": mark_friction, "protective_stop_friction_per_share": stop_friction,
        "protective_stop_spread_per_share": stop_half_spread,
        "protective_stop_slippage_per_share": stop_extra_slippage, "candidate_stop": candidate,
        "improves": improves, "improvement": improvement,
        "minimum_step": minimum_step, "stop_hit": stop_hit,
        "tightened_stop_hit": tightened_stop_hit,
        "trailing_stop": trailing,
    }
