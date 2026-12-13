"""Minimal paper-entry sizing and risk policy.

Only per-trade price/stop validity, risk-based quantity, available cash,
configured position count and the strategy reward/risk floor are evaluated.
No L2 depth, breadth, correlation, portfolio-liquidity or market-wide gates.
"""
from decimal import Decimal

from services.execution_contract import build_executable_order_terms
from services.candidate_economics import round_trip_net_reward_risk, size_quantity_for_risk
from services.trading_costs import calculate_equity_intraday_charges
from services.paper_risk_config import (CASH_UTILIZATION_CAP, MAX_PARTICIPATION_PCT,
    GLOBAL_ACTIVE_STOP_RISK_PCT)


def evaluate_entry_policy(
    *, signal: dict, quote: dict, equity, positions: list[dict],
    active_bar: dict, sector_map: dict, risk_pct="2.00",
    minimum_reward_risk="2.00", max_open_positions=2,
    participation_cap_pct=MAX_PARTICIPATION_PCT, daily_stats=None,
) -> dict:
    """Calculate a cash-funded paper position using only essential trade limits."""
    if not isinstance(positions, list):
        raise ValueError("POSITION_SNAPSHOT_MUST_BE_A_LIST")
    terms = build_executable_order_terms(signal, quote)
    entry = Decimal(terms["entry_price"])
    stop = Decimal(terms["stop_loss"])
    account_equity = Decimal(str(equity))
    if not account_equity.is_finite() or account_equity <= 0:
        raise ValueError("INVALID_ACCOUNT_EQUITY")
    if not isinstance(max_open_positions, int) or isinstance(max_open_positions, bool) or max_open_positions < 1:
        raise ValueError("MAX_OPEN_POSITIONS_MUST_BE_POSITIVE_INTEGER")
    open_positions = [p for p in positions if p.get("status") == "OPEN"]
    if len(open_positions) >= max_open_positions:
        raise ValueError("MAX_OPEN_POSITIONS_REACHED")
    active_stop_risk = Decimal("0")
    for position in open_positions:
        active_entry = Decimal(str(position["entry_price"]))
        active_stop = Decimal(str(position.get("stop_loss") or position.get("initial_stop_loss")))
        active_quantity = int(position["quantity"])
        active_costs = calculate_equity_intraday_charges(
            entry_price=active_entry, exit_price=active_stop,
            quantity=active_quantity, side=position["side"],
        )
        active_stop_risk += (
            abs(active_entry - active_stop) * Decimal(active_quantity)
            + Decimal(str(active_costs["total_charges"]))
        )
    committed = sum(
        (Decimal(str(p["entry_price"])) * Decimal(str(p["quantity"])) for p in open_positions),
        Decimal("0"),
    )
    available_cash = max(Decimal("0"), account_equity * CASH_UTILIZATION_CAP - committed)
    if available_cash <= 0:
        raise ValueError("INSUFFICIENT_PAPER_CASH")
    volume = Decimal(str(active_bar.get("volume") or 0))
    if not volume.is_finite() or volume <= 0:
        raise ValueError("CURRENT_SYMBOL_5M_VOLUME_UNAVAILABLE")
    sizing = size_quantity_for_risk(
        equity=account_equity, entry_price=entry, stop_price=stop,
        side=terms["side"], risk_pct=risk_pct, available_funds=available_cash,
        participation_cap_pct=participation_cap_pct, bar_volume=volume,
        spread_pct=quote["spread_pct"], entry_price_is_executable=True,
    )
    quantity = int(sizing.get("quantity") or 0)
    if quantity < 1:
        raise ValueError(sizing.get("reason") or "PAPER_QUANTITY_ZERO")
    candidate_stop_costs = calculate_equity_intraday_charges(
        entry_price=entry, exit_price=stop, quantity=quantity, side=terms["side"]
    )
    candidate_stop_risk = (
        abs(entry - stop) * Decimal(quantity)
        + Decimal(str(candidate_stop_costs["total_charges"]))
    )
    active_stop_risk_pct = (active_stop_risk + candidate_stop_risk) / account_equity * Decimal("100")
    if active_stop_risk_pct > GLOBAL_ACTIVE_STOP_RISK_PCT:
        raise ValueError("GLOBAL_ACTIVE_STOP_RISK_CAP_REACHED")
    economics = round_trip_net_reward_risk(
        entry_price=entry, stop_price=terms["stop_loss"], target_price=terms["target_price"],
        quantity=quantity, side=terms["side"], spread_pct=quote["spread_pct"],
        entry_price_is_executable=True,
    )
    if Decimal(economics["net_reward_risk"]) < Decimal(str(minimum_reward_risk)):
        raise ValueError("NET_REWARD_RISK_BELOW_MINIMUM:" + economics["net_reward_risk"])
    return {
        "approved": True, "order_terms": terms, "quantity": quantity,
        "sizing": sizing, "economics": economics,
        "risk": {"approved": True, "risk_per_trade_pct": str(risk_pct),
                 "max_open_positions": max_open_positions},
        "available_cash": str(available_cash), "committed_notional": str(committed),
        "position_snapshot_count": len(positions),
        "active_stop_risk_rupees": str(active_stop_risk + candidate_stop_risk),
        "active_stop_risk_pct": str(active_stop_risk_pct),
    }
