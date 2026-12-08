"""Cost-inclusive candidate economics shared by scanner and paper-entry gates."""
from decimal import Decimal, ROUND_FLOOR
from services.trading_costs import calculate_equity_intraday_charges

D = Decimal


def round_trip_net_reward_risk(*, entry_price, stop_price, target_price, quantity, side):
    """Calculate net reward/risk after round-trip charges at stop and target."""
    entry, stop, target = (D(str(v)) for v in (entry_price, stop_price, target_price))
    if min(entry, stop, target) <= 0 or not all(v.is_finite() for v in (entry, stop, target)):
        raise ValueError("Entry, stop and target must be finite and positive")
    side = str(side).upper()
    if side not in {"LONG", "SHORT"} or not isinstance(quantity, int) or isinstance(quantity, bool) or quantity < 1:
        raise ValueError("Invalid side or quantity")
    valid = (side == "LONG" and stop < entry < target) or (side == "SHORT" and target < entry < stop)
    if not valid:
        raise ValueError("Stop/target direction does not match trade side")
    stop_costs = calculate_equity_intraday_charges(entry_price=entry, exit_price=stop, quantity=quantity, side=side)
    target_costs = calculate_equity_intraday_charges(entry_price=entry, exit_price=target, quantity=quantity, side=side)
    gross_risk, gross_reward = abs(entry-stop)*quantity, abs(target-entry)*quantity
    net_risk = gross_risk + D(stop_costs["total_charges"])
    net_reward = gross_reward - D(target_costs["total_charges"])
    net_rr = net_reward/net_risk if net_risk > 0 and net_reward > 0 else D(0)
    return {"quantity":quantity, "gross_reward_rupees":str(gross_reward), "gross_risk_rupees":str(gross_risk),
        "stop_exit_charges_rupees":stop_costs["total_charges"], "target_exit_charges_rupees":target_costs["total_charges"],
        "net_reward_rupees":str(net_reward), "net_risk_rupees":str(net_risk),
        "gross_reward_risk":str(gross_reward/gross_risk) if gross_risk else "0",
        "net_reward_risk":str(net_rr), "minimum_net_reward_risk":"2.00",
        "cost_model":"FYERS_NSE_EQUITY_INTRADAY_PUBLISHED_RATES"}


def size_quantity_for_risk(*, equity, entry_price, stop_price, side, risk_pct="0.50",
                           available_funds=None, participation_cap_pct=None, bar_volume=None):
    """Size using Phase-1 risk budget including itemised charges at the stop."""
    eq, entry, stop = (D(str(v)) for v in (equity, entry_price, stop_price))
    if min(eq, entry, stop) <= 0 or not all(v.is_finite() for v in (eq, entry, stop)):
        raise ValueError("Equity and prices must be finite and positive")
    side = str(side).upper()
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    distance = abs(entry-stop)
    if distance <= 0:
        return {"quantity":0, "reason":"INVALID_STOP_DISTANCE"}
    budget = eq*D(str(risk_pct))/D(100)
    qty = int((budget/distance).to_integral_value(rounding=ROUND_FLOOR))
    if available_funds is not None:
        qty = min(qty, int((D(str(available_funds))*D("0.98")/entry).to_integral_value(rounding=ROUND_FLOOR)))
    if participation_cap_pct is not None and bar_volume is not None:
        qty = min(qty, int((D(str(bar_volume))*D(str(participation_cap_pct))/100).to_integral_value(rounding=ROUND_FLOOR)))
    qty = max(0, qty)
    while qty > 0:
        costs = calculate_equity_intraday_charges(entry_price=entry, exit_price=stop, quantity=qty, side=side)
        total_risk = distance*qty + D(costs["total_charges"])
        if total_risk <= budget:
            return {"quantity":qty, "risk_budget_rupees":str(budget),
                "estimated_stop_risk_rupees":str(total_risk), "estimated_stop_charges_rupees":costs["total_charges"], "reason":None}
        qty -= 1
    return {"quantity":0, "risk_budget_rupees":str(budget), "reason":"QUANTITY_ZERO_AFTER_COST_AND_CAPS"}
