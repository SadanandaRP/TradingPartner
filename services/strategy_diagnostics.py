"""Controlled, research-only sensitivity diagnostics for historical replay."""
from datetime import datetime

from services.backtest import ENTRY_WINDOWS, simulate_trades
from services.strategy_engine import dec
from services.paper_risk_config import historical_simulation_kwargs


def _summary(result):
    diagnostics = result.get("signal_diagnostics") or {}
    return {
        "closed_trades": result.get("closed_trades", 0),
        "starting_equity": result.get("starting_equity"),
        "ending_equity": result.get("ending_equity"),
        "net_pnl": str(dec(result.get("ending_equity", 0)) - dec(result.get("starting_equity", 0))),
        "win_rate_pct": result.get("win_rate_pct"),
        "profit_factor": result.get("profit_factor"),
        "expectancy_net_per_trade": result.get("expectancy_net_per_trade"),
        "max_drawdown_pct": result.get("max_drawdown_pct"),
        "signals_entered": diagnostics.get("entered", 0),
        "signals_rejected": diagnostics.get("rejected", 0),
        "rejections_by_reason": diagnostics.get("rejections_by_reason", {}),
    }


def run_strategy_diagnostics(candles_by_symbol, signals, *, baseline_result):
    """Compare capital and entry-window constraints under the same paper policy."""
    policy_kwargs = historical_simulation_kwargs()
    policy_kwargs.pop("starting_equity", None)
    # Match the primary replay's explicit fixed-cost adjustment. Statutory
    # charges and configured adverse slippage remain enabled in every scenario.
    policy_kwargs["fixed_cost"] = "0"
    baseline_capital = str(baseline_result.get("starting_equity") or "")
    if not baseline_capital:
        raise ValueError("BASELINE_REPLAY_STARTING_CAPITAL_UNAVAILABLE")

    capital_scenarios = {}
    for capital in ("5000", "10000", "15000", "25000"):
        capital_scenarios[capital] = _summary(simulate_trades(
            candles_by_symbol, signals, starting_equity=capital, **policy_kwargs
        ))
    continuous = ((datetime.strptime("09:45", "%H:%M").time(),
                   datetime.strptime("14:45", "%H:%M").time()),)
    counterfactual = simulate_trades(
        candles_by_symbol, signals, starting_equity=baseline_capital,
        entry_windows=continuous, **policy_kwargs
    )
    return {
        "status": "RESEARCH_ONLY",
        "capital_sensitivity": {
            "scenarios": capital_scenarios,
            "risk_pct_unchanged": policy_kwargs["risk_pct"],
            "warning": "Hypothetical capital scenarios vary starting capital only; configured paper risk limits, statutory costs and slippage remain fixed. Not forecasts or funding recommendations.",
        },
        "entry_window_sensitivity": {
            "baseline_windows_ist": [[a.strftime("%H:%M"), b.strftime("%H:%M")] for a, b in ENTRY_WINDOWS],
            "counterfactual_window_ist": [["09:45", "14:45"]],
            "baseline": _summary(baseline_result),
            "counterfactual": _summary(counterfactual),
            "warning": "Counterfactual only; uses the same capital, risk policy and cost assumptions as the primary replay. Does not alter production scanner or authorize entries. End time is exclusive.",
        },
        "controls_held_constant": {
            **policy_kwargs, "starting_equity": baseline_capital,
            "score_threshold": "75",
            "live_orders_enabled": False, "entry_authorized": False,
        },
    }
