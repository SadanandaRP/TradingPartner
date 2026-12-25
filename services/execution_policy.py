"""Paper-entry sizing, daily security-control and essential risk policy.

The strategy path checks the current daily security master, per-trade price/stop
validity, risk-based quantity, available MIS margin, configured position count
and net reward/risk. Final broker commit independently rechecks the security
master, socket L2 size, candle participation and serialized account risk.
"""
from decimal import Decimal, InvalidOperation

from services.execution_contract import build_executable_order_terms
from services.candidate_economics import round_trip_net_reward_risk, size_quantity_for_risk
from services.paper_risk_config import (
    CASH_UTILIZATION_CAP, MAX_PARTICIPATION_PCT, GLOBAL_ACTIVE_STOP_RISK_PCT,
    MIS_MAX_LEVERAGE, MAX_OPEN_POSITIONS, RISK_PER_TRADE_PCT, MINIMUM_REWARD_RISK,
)


def evaluate_entry_policy(
    *, signal: dict, quote: dict, equity, positions: list[dict],
    active_bar: dict, sector_map: dict, risk_pct="2.00",
    minimum_reward_risk="2.00", max_open_positions=None,
    participation_cap_pct=MAX_PARTICIPATION_PCT, daily_stats=None,
    security_control=None,
) -> dict:
    """Calculate a 4x-capped simulated MIS position using essential trade limits."""
    if not isinstance(positions, list):
        raise ValueError("POSITION_SNAPSHOT_MUST_BE_A_LIST")
    if (max_open_positions is not None
            and (not isinstance(max_open_positions, int)
                 or isinstance(max_open_positions, bool)
                 or max_open_positions != MAX_OPEN_POSITIONS)):
        raise ValueError("MAX_OPEN_POSITIONS_MUST_MATCH_CONFIGURED_LIMIT")
    max_open_positions = MAX_OPEN_POSITIONS
    try:
        requested_risk_pct = Decimal(str(risk_pct))
        requested_minimum_rr = Decimal(str(minimum_reward_risk))
        requested_participation_pct = Decimal(str(participation_cap_pct))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("PAPER_ENTRY_POLICY_LIMIT_CONFIGURATION_INVALID")
    if (not requested_risk_pct.is_finite() or requested_risk_pct <= 0
            or requested_risk_pct > RISK_PER_TRADE_PCT):
        raise ValueError("RISK_PER_TRADE_EXCEEDS_CONFIGURED_LIMIT")
    if (not requested_minimum_rr.is_finite()
            or requested_minimum_rr < MINIMUM_REWARD_RISK):
        raise ValueError("MINIMUM_REWARD_RISK_BELOW_CONFIGURED_FLOOR")
    if (not requested_participation_pct.is_finite()
            or requested_participation_pct <= 0
            or requested_participation_pct > MAX_PARTICIPATION_PCT):
        raise ValueError("PARTICIPATION_CAP_EXCEEDS_CONFIGURED_LIMIT")
    terms = build_executable_order_terms(signal, quote)
    security_decision = None
    if security_control is not None:
        from services.security_controls import evaluate_security_control
        security_decision = evaluate_security_control(
            security_control, side=terms["side"], ltp=quote.get("ltp"),
        )
        if not security_decision["allowed"]:
            raise ValueError("SECURITY_REGULATORY_CONTROL_BLOCKED:"
                             + ",".join(security_decision["reasons"]))
    bid=Decimal(str(quote.get("bid")));ask=Decimal(str(quote.get("ask")))
    midpoint=(bid+ask)/Decimal("2")
    if not bid.is_finite() or not ask.is_finite() or bid<=0 or ask<bid or midpoint<=0:
        raise ValueError("VALID_TWO_SIDED_QUOTE_REQUIRED_FOR_CANONICAL_SPREAD")
    # Derive spread from the exact executable bid/ask pair rechecked by broker.
    canonical_spread_pct=(ask-bid)/midpoint*Decimal("100")
    entry = Decimal(terms["entry_price"])
    stop = Decimal(terms["stop_loss"])
    account_equity = Decimal(str(equity))
    if not account_equity.is_finite() or account_equity <= 0:
        raise ValueError("INVALID_ACCOUNT_EQUITY")
    if not isinstance(max_open_positions, int) or isinstance(max_open_positions, bool) or max_open_positions < 1:
        raise ValueError("MAX_OPEN_POSITIONS_MUST_BE_POSITIVE_INTEGER")
    from services.paper_performance import is_test_or_demo_trade
    open_positions = [
        p for p in positions
        if p.get("status") == "OPEN" and not is_test_or_demo_trade(p)
    ]
    if len(open_positions) >= max_open_positions:
        raise ValueError("MAX_OPEN_POSITIONS_REACHED")
    from services.risk import active_position_stop_risk
    active_stop_risk, risk_issues, legacy_spread_proxy_symbols = active_position_stop_risk(open_positions, include_details=True)
    if risk_issues:
        raise ValueError("ACTIVE_POSITION_STOP_RISK_UNAVAILABLE:" + ",".join(risk_issues))
    committed_notional = sum(
        (Decimal(str(p["entry_price"])) * Decimal(str(p["quantity"])) for p in open_positions),
        Decimal("0"),
    )
    committed_margin = Decimal("0")
    for position in open_positions:
        try:
            raw_leverage = position.get("mis_leverage_factor")
            raw_leverage = "1.00" if raw_leverage is None or str(raw_leverage).strip() == "" else raw_leverage
            position_leverage = Decimal(str(raw_leverage))
        except (InvalidOperation, TypeError, ValueError):
            raise ValueError("OPEN_POSITION_MIS_LEVERAGE_STATE_INVALID")
        if (not position_leverage.is_finite() or position_leverage < 1
                or position_leverage > MIS_MAX_LEVERAGE):
            raise ValueError("OPEN_POSITION_MIS_LEVERAGE_STATE_INVALID")
        position_notional = Decimal(str(position["entry_price"])) * Decimal(str(position["quantity"]))
        committed_margin += position_notional / position_leverage
    margin_budget = max(Decimal("0"), account_equity * CASH_UTILIZATION_CAP - committed_margin)
    if margin_budget <= 0:
        raise ValueError("INSUFFICIENT_PAPER_MIS_MARGIN")
    volume = Decimal(str(active_bar.get("volume") or 0))
    if not volume.is_finite() or volume <= 0:
        raise ValueError("CURRENT_SYMBOL_5M_VOLUME_UNAVAILABLE")
    sizing = size_quantity_for_risk(
        equity=account_equity, entry_price=entry, stop_price=stop,
        side=terms["side"], risk_pct=str(requested_risk_pct), available_funds=margin_budget,
        leverage_factor=MIS_MAX_LEVERAGE,
        participation_cap_pct=requested_participation_pct, bar_volume=volume,
        spread_pct=canonical_spread_pct, entry_price_is_executable=True,
        tick_size=terms["tick_size"],
    )
    quantity = int(sizing.get("quantity") or 0)
    if quantity < 1:
        raise ValueError(sizing.get("reason") or "PAPER_QUANTITY_ZERO")
    # Reuse the exact stop-risk estimate from the sizing calculation; it
    # includes observed spread, the configured adverse stop-slippage allowance,
    # and itemised charges rather than a cheaper second calculation.
    candidate_stop_risk = Decimal(str(sizing["estimated_stop_risk_rupees"]))
    active_stop_risk_pct = (active_stop_risk + candidate_stop_risk) / account_equity * Decimal("100")
    if active_stop_risk_pct > GLOBAL_ACTIVE_STOP_RISK_PCT:
        raise ValueError("GLOBAL_ACTIVE_STOP_RISK_CAP_REACHED")
    economics = round_trip_net_reward_risk(
        entry_price=entry, stop_price=terms["stop_loss"], target_price=terms["target_price"],
        quantity=quantity, side=terms["side"], spread_pct=canonical_spread_pct,
        entry_price_is_executable=True, tick_size=terms["tick_size"],
    )
    if Decimal(economics["net_reward_risk"]) < requested_minimum_rr:
        raise ValueError("NET_REWARD_RISK_BELOW_MINIMUM:" + economics["net_reward_risk"])
    return {
        "approved": True, "order_terms": terms, "quantity": quantity,
        "sizing": sizing, "economics": economics,
        "risk": {"approved": True, "risk_per_trade_pct": str(risk_pct),
                 "max_open_positions": max_open_positions},
        "mis_product_type":"INTRADAY", "mis_max_leverage":str(MIS_MAX_LEVERAGE),
        "available_margin":str(margin_budget), "committed_notional":str(committed_notional),
        "committed_margin":str(committed_margin),
        "candidate_notional":str(entry*Decimal(quantity)),
        "candidate_margin":str(entry*Decimal(quantity)/MIS_MAX_LEVERAGE),
        "position_snapshot_count": len(positions), "canonical_spread_pct": str(canonical_spread_pct),
        "active_stop_risk_rupees": str(active_stop_risk + candidate_stop_risk),
        "legacy_spread_proxy_symbols": legacy_spread_proxy_symbols,
        "active_stop_risk_pct": str(active_stop_risk_pct),
        "security_control": security_decision,
    }
