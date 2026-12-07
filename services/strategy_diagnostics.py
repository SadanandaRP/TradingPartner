"""Controlled, research-only sensitivity diagnostics for historical replay.

These scenarios never authorize entries and never alter production scanner or
paper-entry policy. They vary one research dimension at a time while preserving
the historical worker's current risk and loss controls.
"""
from datetime import datetime
from services.backtest import ENTRY_WINDOWS, simulate_trades

IST_OPEN = datetime.strptime("09:45", "%H:%M").time()
IST_CLOSE = datetime.strptime("14:45", "%H:%M").time()

BASELINE = {
    "risk_pct": ".10",
    "max_slots": 4,
    "max_daily_losses": 3,
    "daily_loss_limit_pct": "1.5",
    "fee_rate": ".0005",
    "fixed_cost": "0",
    "slippage_per_share": "0",
}


def _summary(result):
    diagnostics = result.get("signal_diagnostics") or {}
    return {
        "closed_trades": result.get("closed_trades", 0),
        "starting_equity": result.get("starting_equity"),
        "ending_equity": result.get("ending_equity"),
        "net_pnl": str(float(result.get("ending_equity", 0)) - float(result.get("starting_equity", 0))),
        "win_rate_pct": result.get("win_rate_pct"),
        "profit_factor": result.get("profit_factor"),
        "expectancy_net_per_trade": result.get("expectancy_net_per_trade"),
        "max_drawdown_pct": result.get("max_drawdown_pct"),
        "signals_entered": diagnostics.get("entered", 0),
        "signals_rejected": diagnostics.get("rejected", 0),
        "rejections_by_reason": diagnostics.get("rejections_by_reason", {}),
    }


def run_strategy_diagnostics(candles_by_symbol, signals, *, baseline_result):
    """Compare capital and entry-window constraints without tuning strategy/risk."""
    capital_scenarios = {}
    for capital in ("5000", "10000", "15000", "25000"):
        result = simulate_trades(
            candles_by_symbol, signals, starting_equity=capital, **BASELINE
        )
        capital_scenarios[capital] = _summary(result)

    continuous_window = ((IST_OPEN, IST_CLOSE),)
    window_result = simulate_trades(
        candles_by_symbol, signals, starting_equity="5000",
        entry_windows=continuous_window, **BASELINE
    )
    return {
        "status": "RESEARCH_ONLY",
        "capital_sensitivity": {
            "scenarios": capital_scenarios,
            "risk_pct_unchanged": BASELINE["risk_pct"],
            "warning": "Capital scenarios are hypothetical and use identical signals, fees and risk controls. They are not forecasts or funding recommendations.",
        },
        "entry_window_sensitivity": {
            "baseline_windows_ist": [
                [start.strftime("%H:%M"), end.strftime("%H:%M")]
                for start, end in ENTRY_WINDOWS
            ],
            "counterfactual_window_ist": [["09:45", "14:45"]],
            "baseline": _summary(baseline_result),
            "counterfactual": _summary(window_result),
            "warning": "Counterfactual only. It does not change production scanner hours or authorize entries. The 14:45 upper boundary is exclusive.",
        },
        "controls_held_constant": {
            "risk_pct": BASELINE["risk_pct"],
            "max_slots": BASELINE["max_slots"],
            "max_daily_losses": BASELINE["max_daily_losses"],
            "daily_loss_limit_pct": BASELINE["daily_loss_limit_pct"],
            "fee_rate_per_side": BASELINE["fee_rate"],
            "slippage_per_share_per_side": BASELINE["slippage_per_share"],
            "score_threshold": "75",
            "live_orders_enabled": False,
            "entry_authorized": False,
        },
    }
