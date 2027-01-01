"""Controlled, research-only sensitivity diagnostics for historical replay."""
from services.backtest import ENTRY_WINDOWS, simulate_trades
from services.strategy_engine import dec
from services.historical_replay_policy import historical_simulation_kwargs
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
        "signals_entered": diagnostics.get("entered", 0),
        "signals_rejected": diagnostics.get("rejected", 0),
        "rejections_by_reason": diagnostics.get("rejections_by_reason", {}),
    }


def run_strategy_diagnostics(candles_by_symbol, signals, *, baseline_result,
                              atr_candles_by_symbol=None):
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
            candles_by_symbol, signals, starting_equity=capital,
            atr_candles_by_symbol=atr_candles_by_symbol, **policy_kwargs
        ))
    gold_master_v2 = bool(policy_kwargs.get("gold_master_v2"))
    if gold_master_v2:
        entry_window_sensitivity = {
            "status": "NOT_APPLICABLE_GOLD_MASTER_V2_FIXED_ENTRY_WINDOW",
            "baseline_windows_ist": [["09:30", "15:00"]],
            "counterfactual_window_ist": None,
            "baseline": _summary(baseline_result),
            "counterfactual": None,
            "warning": "Gold Master v2.0 has a fixed 09:30–15:00 IST entry window. Legacy 09:45–11:30 counterfactuals are not applicable and were not run.",
        }
    else:
        counterfactual = simulate_trades(
            candles_by_symbol, signals, starting_equity=baseline_capital,
            entry_windows=ENTRY_WINDOW_COUNTERFACTUAL,
            atr_candles_by_symbol=atr_candles_by_symbol, **policy_kwargs
        )
        entry_window_sensitivity = {
            "baseline_windows_ist": [[a.strftime("%H:%M"), b.strftime("%H:%M")] for a, b in ENTRY_WINDOWS],
            "counterfactual_window_ist": [[a.strftime("%H:%M"), b.strftime("%H:%M")] for a, b in ENTRY_WINDOW_COUNTERFACTUAL],
            "baseline": _summary(baseline_result),
            "counterfactual": _summary(counterfactual),
            "warning": "Morning-only 09:45–11:30 counterfactual versus the 09:45–14:45 baseline; same signals, capital, risk and costs. End time is exclusive. Research only.",
        }
    return {
        "status": "RESEARCH_ONLY",
        "capital_sensitivity": {
            "scenarios": capital_scenarios,
            "risk_pct_unchanged": policy_kwargs["risk_pct"],
            "warning": (
                "Hypothetical capital scenarios vary starting capital only; statutory costs and the Gold Master v2.0 execution-cost buffer remain fixed. "
                "The separate generic per-share slippage setting is disabled for v2.0. Not forecasts or funding recommendations."
                if gold_master_v2 else
                "Hypothetical capital scenarios vary starting capital only; configured paper risk limits, statutory costs and slippage remain fixed. Not forecasts or funding recommendations."
            ),
        },
        "entry_window_sensitivity": entry_window_sensitivity,
        "controls_held_constant": {
            **{
                key: value for key, value in policy_kwargs.items()
                if not gold_master_v2 or key not in {
                    "slippage_per_share", "cash_utilization_cap", "max_participation_pct", "max_daily_losses", "daily_loss_limit_pct"
                }
            },
            "starting_equity": baseline_capital,
            "legacy_generic_settings_not_applied": (
                {
                    key: policy_kwargs[key]
                    for key in ("slippage_per_share", "cash_utilization_cap", "max_participation_pct", "max_daily_losses", "daily_loss_limit_pct")
                } if gold_master_v2 else {}
            ),
            "score_threshold": "NOT_APPLICABLE_FIXED_PRIORITY_RANKING" if gold_master_v2 else "ADAPTIVE_75_STRONG_82_WEAK",
            "live_orders_enabled": False, "entry_authorized": False,
        },
    }
