"""Shared pre-trade policy used by every execution adapter.

This module contains no broker calls and no account-mode assumptions. It
calculates executable order terms, cash/risk sizing, net reward/risk and
portfolio risk approval from one immutable position snapshot.
"""
from decimal import Decimal

from services.execution_contract import build_executable_order_terms
from services.candidate_economics import round_trip_net_reward_risk, size_quantity_for_risk
from services.risk import assess_new_entry
from services.paper_risk_config import (
    CASH_UTILIZATION_CAP, MAX_PARTICIPATION_PCT, MAX_PAPER_QUANTITY,
)
from services.portfolio_observations import (
    build_portfolio_liquidity_book,
    build_pairwise_correlation_matrix,
)


def evaluate_entry_policy(
    *, signal: dict, quote: dict, equity, positions: list[dict],
    active_bar: dict, sector_map: dict, risk_pct="0.50",
    minimum_reward_risk="2.00", max_open_positions=2,
    participation_cap_pct=MAX_PARTICIPATION_PCT,
    max_quantity=MAX_PAPER_QUANTITY, daily_stats=None,
) -> dict:
    """Return shared order sizing/economics/risk decision; never submits an order."""
    if not isinstance(positions, list):
        raise ValueError("POSITION_SNAPSHOT_MUST_BE_A_LIST")
    terms = build_executable_order_terms(signal, quote)
    entry = Decimal(terms["entry_price"])
    stop = Decimal(terms["stop_loss"])
    target = Decimal(terms["target_price"])
    tick_size = Decimal(terms["tick_size"])
    account_equity = Decimal(str(equity))
    if not account_equity.is_finite() or account_equity <= 0:
        raise ValueError("INVALID_ACCOUNT_EQUITY")
    volume = Decimal(str(active_bar.get("volume") or 0))
    if not volume.is_finite() or volume <= 0:
        raise ValueError("MISSING_CURRENT_5M_BAR_VOLUME_PARTICIPATION_BLOCK")

    committed = sum(
        (Decimal(str(p["entry_price"])) * Decimal(str(p["quantity"]))
         for p in positions if p.get("status") == "OPEN"),
        Decimal("0"),
    )
    available_cash = max(Decimal("0"), account_equity - committed)
    if not isinstance(max_open_positions, int) or isinstance(max_open_positions, bool) or max_open_positions < 1:
        raise ValueError("MAX_OPEN_POSITIONS_MUST_BE_POSITIVE_INTEGER")
    if not isinstance(max_quantity, int) or isinstance(max_quantity, bool) or max_quantity < 1:
        raise ValueError("MAX_QUANTITY_MUST_BE_POSITIVE_INTEGER")
    effective_max_quantity = min(max_quantity, MAX_PAPER_QUANTITY)
    # Reserve an equal share of the permitted cash pool for each configured slot.
    # This prevents the first entry from consuming the cash intended for slot two.
    per_slot_cash = account_equity * CASH_UTILIZATION_CAP / Decimal(max_open_positions)
    candidate_cash = min(available_cash, per_slot_cash)
    sizing = size_quantity_for_risk(
        equity=account_equity, entry_price=entry, stop_price=stop,
        side=terms["side"], risk_pct=risk_pct, available_funds=candidate_cash,
        max_quantity=effective_max_quantity,
        participation_cap_pct=participation_cap_pct, bar_volume=volume,
        spread_pct=quote["spread_pct"], entry_price_is_executable=True,
    )
    depth = quote.get("ask_top_qty") if terms["side"] == "LONG" else quote.get("bid_top_qty")
    if not isinstance(depth, int) or isinstance(depth, bool) or depth <= 0:
        raise ValueError("NO_VERIFIED_ENTRY_TOP_OF_BOOK_DEPTH")
    quantity = min(effective_max_quantity, int(sizing["quantity"]), depth)
    if quantity < 1:
        raise ValueError(sizing.get("reason") or "QUANTITY_ZERO_AFTER_COST_AND_CAPS")

    economics = round_trip_net_reward_risk(
        entry_price=entry, stop_price=stop, target_price=target,
        quantity=quantity, side=terms["side"], spread_pct=quote["spread_pct"],
        entry_price_is_executable=True,
    )
    net_rr = Decimal(economics["net_reward_risk"])
    if net_rr < Decimal(str(minimum_reward_risk)):
        raise ValueError("NET_REWARD_RISK_BELOW_PHASE_1_MINIMUM:" + economics["net_reward_risk"])

    liquidity_book = build_portfolio_liquidity_book(
        positions, {"symbol": signal["symbol"], "side": terms["side"],
                    "quantity": quantity, "quote": quote, "active_bar": active_bar}
    )
    open_symbols = [p["symbol"] for p in positions if p.get("status") == "OPEN"]
    correlation_matrix = build_pairwise_correlation_matrix(open_symbols + [signal["symbol"]])
    observed_spread_bps = str(Decimal(str(quote["spread_pct"])) * Decimal("100"))
    risk = assess_new_entry(
        quantity, str(entry), str(stop), positions, equity=str(account_equity),
        target_price=str(target), side=terms["side"], symbol=signal["symbol"],
        sector=sector_map.get(signal["symbol"]), liquidity_positions=liquidity_book,
        observed_spread_bps=observed_spread_bps,
        correlation_matrix=correlation_matrix, max_open_positions=max_open_positions,
        daily_stats_override=daily_stats,
    )
    if not risk["approved"]:
        raise ValueError(",".join(risk["reasons"]))
    return {
        "approved": True, "order_terms": terms, "quantity": quantity,
        "sizing": sizing, "economics": economics, "risk": risk,
        "available_cash": str(available_cash), "candidate_cash_limit": str(candidate_cash),
        "per_slot_cash_limit": str(per_slot_cash), "committed_notional": str(committed),
        "position_snapshot_count": len(positions),
    }
