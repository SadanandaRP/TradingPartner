"""Cost-inclusive candidate economics shared by scanner and paper-entry gates."""
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING
from services.trading_costs import calculate_equity_intraday_charges
from services.paper_risk_config import (CASH_UTILIZATION_CAP, PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER)

D = Decimal


def _execution_prices(entry, stop, target, side, spread_pct, entry_price_is_executable):
    # Missing observed spread is unknown; zero is only an arithmetic placeholder
    # for research estimates and is explicitly reported as unknown.
    # Executable paper entries always supply a measured two-sided spread.
    spread = D("0") if spread_pct is None else D(str(spread_pct))
    if not spread.is_finite() or spread < 0:
        raise ValueError("Spread percentage must be finite and non-negative")
    half_spread = entry * spread / D(200)
    entry_slip = D(0) if entry_price_is_executable else half_spread
    exit_slip = half_spread
    if side == "LONG":
        return entry + entry_slip, stop - exit_slip, target - exit_slip, entry_slip, exit_slip
    return entry - entry_slip, stop + exit_slip, target + exit_slip, entry_slip, exit_slip


def _adverse_tick_fill(price, side, tick_size=None):
    """Round a modeled stop-market fill adversely to the instrument tick."""
    value = D(str(price))
    if tick_size is None:
        return value
    tick = D(str(tick_size))
    if not tick.is_finite() or tick <= 0:
        raise ValueError("STOP_RISK_TICK_SIZE_INVALID")
    rounding = ROUND_FLOOR if side == "LONG" else ROUND_CEILING
    return (value / tick).to_integral_value(rounding=rounding) * tick


def _additional_stop_slippage(entry, spread_pct):
    """Adverse stop-market allowance beyond the ordinary exit half-spread."""
    spread = D("0") if spread_pct is None else D(str(spread_pct))
    return (entry * spread / D(100)) * PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER


def stop_risk_rupees(*, entry_price, stop_price, quantity, side,
                     spread_pct, slippage_multiplier=None, tick_size=None):
    """Return cost-inclusive adverse stop risk for an already-open position.

    Entry is an executed price. The stop exit includes the ordinary half-spread,
    the configured additional adverse stop-market allowance, and itemised charges.
    """
    entry, stop = D(str(entry_price)), D(str(stop_price))
    side = str(side).upper()
    if (not entry.is_finite() or not stop.is_finite() or min(entry, stop) <= 0
            or side not in {"LONG", "SHORT"}
            or not isinstance(quantity, int) or isinstance(quantity, bool) or quantity < 1):
        raise ValueError("INVALID_OPEN_POSITION_STOP_RISK_INPUT")
    if (side == "LONG" and stop >= entry) or (side == "SHORT" and stop <= entry):
        raise ValueError("OPEN_POSITION_STOP_DIRECTION_INVALID")
    spread = D(str(spread_pct))
    multiplier = (PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER if slippage_multiplier is None
                  else D(str(slippage_multiplier)))
    if not spread.is_finite() or spread < 0 or not multiplier.is_finite() or multiplier < 0:
        raise ValueError("OPEN_POSITION_SPREAD_OR_SLIPPAGE_ASSUMPTION_INVALID")
    half_spread = entry * spread / D(200)
    extra_slippage = entry * spread / D(100) * multiplier
    raw_stop_fill = (stop - half_spread - extra_slippage if side == "LONG"
                     else stop + half_spread + extra_slippage)
    stop_fill = _adverse_tick_fill(raw_stop_fill, side, tick_size)
    if stop_fill <= 0:
        raise ValueError("OPEN_POSITION_STOP_FILL_NON_POSITIVE")
    charges = calculate_equity_intraday_charges(
        entry_price=entry, exit_price=stop_fill, quantity=quantity, side=side
    )
    gross_risk = abs(entry - stop_fill) * quantity
    return {
        "risk_rupees": str(gross_risk + D(str(charges["total_charges"]))),
        "stop_fill_price": str(stop_fill),
        "tick_size": str(tick_size) if tick_size is not None else None,
        "stop_extra_slippage_per_share": str(extra_slippage),
        "stop_exit_charges_rupees": str(charges["total_charges"]),
        "spread_pct": str(spread),
        "slippage_multiplier": str(multiplier),
    }


def round_trip_net_reward_risk(*, entry_price, stop_price, target_price, quantity, side,
                               spread_pct=None, entry_price_is_executable=False, tick_size=None):
    """Calculate net reward/risk after itemised charges and observed-spread slippage."""
    entry, stop, target = (D(str(v)) for v in (entry_price, stop_price, target_price))
    if min(entry, stop, target) <= 0 or not all(v.is_finite() for v in (entry, stop, target)):
        raise ValueError("Entry, stop and target must be finite and positive")
    side = str(side).upper()
    if side not in {"LONG", "SHORT"} or not isinstance(quantity, int) or isinstance(quantity, bool) or quantity < 1:
        raise ValueError("Invalid side or quantity")
    valid = (side == "LONG" and stop < entry < target) or (side == "SHORT" and target < entry < stop)
    if not valid:
        raise ValueError("Stop/target direction does not match trade side")
    entry_fill, stop_fill, target_fill, entry_slip, exit_slip = _execution_prices(
        entry, stop, target, side, spread_pct, entry_price_is_executable)
    stop_extra_slip = _additional_stop_slippage(entry, spread_pct)
    raw_stop_fill = stop_fill - stop_extra_slip if side == "LONG" else stop_fill + stop_extra_slip
    stop_fill = _adverse_tick_fill(raw_stop_fill, side, tick_size)
    tick_rounding_slippage = abs(stop_fill - raw_stop_fill)
    if min(entry_fill, stop_fill, target_fill) <= 0:
        raise ValueError("Slippage-adjusted execution price must remain positive")
    stop_costs = calculate_equity_intraday_charges(entry_price=entry_fill, exit_price=stop_fill, quantity=quantity, side=side)
    target_costs = calculate_equity_intraday_charges(entry_price=entry_fill, exit_price=target_fill, quantity=quantity, side=side)
    gross_risk, gross_reward = abs(entry_fill-stop_fill)*quantity, abs(target_fill-entry_fill)*quantity
    net_risk = gross_risk + D(stop_costs["total_charges"])
    net_reward = gross_reward - D(target_costs["total_charges"])
    net_rr = net_reward/net_risk if net_risk > 0 and net_reward > 0 else D(0)
    slippage_rupees = (entry_slip + exit_slip + stop_extra_slip + tick_rounding_slippage) * quantity
    return {"quantity":quantity, "gross_reward_rupees":str(gross_reward), "gross_risk_rupees":str(gross_risk),
        "stop_exit_charges_rupees":stop_costs["total_charges"], "target_exit_charges_rupees":target_costs["total_charges"],
        "slippage_allowance_rupees":str(slippage_rupees), "spread_pct_assumption":str(D(str(spread_pct))) if spread_pct is not None else None,
        "spread_observed":spread_pct is not None,
        "entry_fill_price":str(entry_fill), "stop_fill_price":str(stop_fill), "target_fill_price":str(target_fill),
        "net_reward_rupees":str(net_reward), "net_risk_rupees":str(net_risk),
        "gross_reward_risk":str(gross_reward/gross_risk) if gross_risk else "0",
        "net_reward_risk":str(net_rr), "minimum_net_reward_risk":"2.00",
        "entry_price_is_executable":bool(entry_price_is_executable),
        "stop_extra_slippage_per_share":str(stop_extra_slip),
        "stop_tick_rounding_slippage_per_share":str(tick_rounding_slippage),
        "stop_slippage_spread_multiplier":str(PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER),
        "cost_model":"FYERS_NSE_EQUITY_INTRADAY_CHARGES_PLUS_OBSERVED_SPREAD_AND_ADVERSE_STOP_SLIPPAGE"}


def size_quantity_for_risk(*, equity, entry_price, stop_price, side, risk_pct="2.00",
                           available_funds=None, leverage_factor="1.00",
                           participation_cap_pct=None, bar_volume=None,
                           spread_pct=None, entry_price_is_executable=False, tick_size=None):
    """Size using stop risk, margin buying power and volume participation.

    ``available_funds`` is the remaining margin budget. ``leverage_factor``
    converts that margin budget into a gross-notional ceiling. The default 1x
    preserves cash-funded sizing for callers that do not opt into MIS.
    """
    eq, entry, stop = (D(str(v)) for v in (equity, entry_price, stop_price))
    if min(eq, entry, stop) <= 0 or not all(v.is_finite() for v in (eq, entry, stop)):
        raise ValueError("Equity and prices must be finite and positive")
    side = str(side).upper()
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    leverage = D(str(leverage_factor))
    if not leverage.is_finite() or leverage < 1:
        raise ValueError("leverage_factor must be finite and at least 1")
    distance = abs(entry-stop)
    if distance <= 0:
        return {"quantity":0, "reason":"INVALID_STOP_DISTANCE"}
    budget = eq*D(str(risk_pct))/D(100)
    qty = int((budget/distance).to_integral_value(rounding=ROUND_FLOOR))
    if available_funds is not None:
        margin_budget = D(str(available_funds))
        if not margin_budget.is_finite() or margin_budget < 0:
            raise ValueError("available_funds must be finite and non-negative")
        qty = min(qty, int(((margin_budget*leverage)/entry).to_integral_value(rounding=ROUND_FLOOR)))
    if participation_cap_pct is not None and bar_volume is not None:
        qty = min(qty, int((D(str(bar_volume))*D(str(participation_cap_pct))/100).to_integral_value(rounding=ROUND_FLOOR)))
    qty = max(0, qty)
    while qty > 0:
        entry_fill, stop_fill, _, entry_slip, exit_slip = _execution_prices(
            entry, stop, stop, side, spread_pct, entry_price_is_executable)
        stop_extra_slip = _additional_stop_slippage(entry, spread_pct)
        raw_stop_fill = stop_fill - stop_extra_slip if side == "LONG" else stop_fill + stop_extra_slip
        stop_fill = _adverse_tick_fill(raw_stop_fill, side, tick_size)
        tick_rounding_slippage = abs(stop_fill - raw_stop_fill)
        costs = calculate_equity_intraday_charges(entry_price=entry_fill, exit_price=stop_fill, quantity=qty, side=side)
        total_risk = abs(entry_fill-stop_fill)*qty + D(costs["total_charges"])
        if total_risk <= budget:
            notional = entry*qty
            return {"quantity":qty, "risk_budget_rupees":str(budget),
                "estimated_stop_risk_rupees":str(total_risk), "estimated_stop_charges_rupees":costs["total_charges"],
                "notional_rupees":str(notional), "estimated_margin_rupees":str(notional/leverage),
                "leverage_factor":str(leverage),
                "slippage_allowance_rupees":str((entry_slip+exit_slip+stop_extra_slip+tick_rounding_slippage)*qty),
                "stop_extra_slippage_per_share":str(stop_extra_slip),
                "stop_tick_rounding_slippage_per_share":str(tick_rounding_slippage), "reason":None}
        qty -= 1
    return {"quantity":0, "risk_budget_rupees":str(budget), "notional_rupees":"0",
        "estimated_margin_rupees":"0", "leverage_factor":str(leverage),
        "reason":"QUANTITY_ZERO_AFTER_COST_AND_CAPS"}
