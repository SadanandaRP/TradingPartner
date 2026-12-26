"""Controlled, research-only sensitivity diagnostics for historical replay."""
from services.backtest import ENTRY_WINDOWS, simulate_trades
from services.strategy_engine import dec
from services.paper_risk_config import historical_simulation_kwargs
from services.historical_replay_policy import ENTRY_WINDOW_COUNTERFACTUAL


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
        "mean_realised_r": result.get("mean_realised_r"),
        "realised_r_coverage_count": result.get("realised_r_coverage_count"),
        "average_winning_realised_r": result.get("average_winning_realised_r"),
        "average_losing_realised_r": result.get("average_losing_realised_r"),
        "expectancy_on_estimated_stop_risk": result.get("expectancy_on_estimated_stop_risk"),
        "total_estimated_costs": result.get("total_estimated_costs"),
        "target_mode": result.get("target_mode"),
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
    counterfactual = simulate_trades(
        candles_by_symbol, signals, starting_equity=baseline_capital,
        entry_windows=ENTRY_WINDOW_COUNTERFACTUAL, **policy_kwargs
    )
    fixed_target = simulate_trades(
        candles_by_symbol, signals, starting_equity=baseline_capital,
        target_mode="FIXED_TARGET", **policy_kwargs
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
            "counterfactual_window_ist": [[a.strftime("%H:%M"), b.strftime("%H:%M")] for a, b in ENTRY_WINDOW_COUNTERFACTUAL],
            "baseline": _summary(baseline_result),
            "counterfactual": _summary(counterfactual),
            "warning": "Morning-only 09:45–11:30 counterfactual versus the 09:45–14:45 baseline; same signals, capital, risk and costs. End time is exclusive. Research only.",
        },
        "exit_mode_sensitivity": {
            "same_entry_signals": True,
            "same_starting_equity": baseline_capital,
            "same_risk_and_cost_policy": True,
            "trailing_stop_eod": _summary(baseline_result),
            "fixed_target": _summary(fixed_target),
            "warning": "Compares the same generated entry signals and portfolio policy; only exit mode changes. OHLC path ambiguity and historical execution limitations still apply. Research only; does not alter live exits.",
        },
        "controls_held_constant": {
            **policy_kwargs, "starting_equity": baseline_capital,
            "score_threshold": "75",
            "live_orders_enabled": False, "entry_authorized": False,
        },
    }
