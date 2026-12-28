"""Historical trade-outcome diagnostics; bootstrap and ruin figures are research scenarios."""
from decimal import Decimal
import random

from services.strategy_engine import dec
from services.historical_replay_policy import (
    MINIMUM_OUTCOME_SAMPLE_TRADES,
    OUTCOME_BOOTSTRAP_SAMPLES,
    OUTCOME_BOOTSTRAP_SEED,
    OUTCOME_RUIN_SIMULATION_TRADES,
    OUTCOME_RUIN_RISK_FRACTION,
    OUTCOME_RUIN_CAPITAL_FLOOR,
    OUTCOME_RUIN_PER_TRADE_FLOOR,
    OUTCOME_CONFIDENCE_INTERVAL_LOWER_FRACTION,
    OUTCOME_CONFIDENCE_INTERVAL_UPPER_FRACTION,
    OUTCOME_VAR_TAIL_FRACTION,
    OUTCOME_LEGACY_COMPATIBILITY_HORIZON_TRADES,
)


def validate_outcomes(r_multiples, *, bootstrap_samples=OUTCOME_BOOTSTRAP_SAMPLES,
                      seed=OUTCOME_BOOTSTRAP_SEED,
                      minimum_trades=MINIMUM_OUTCOME_SAMPLE_TRADES,
                      ruin_simulation_trades=OUTCOME_RUIN_SIMULATION_TRADES,
                      ruin_risk_fraction=OUTCOME_RUIN_RISK_FRACTION,
                      ruin_capital_floor=OUTCOME_RUIN_CAPITAL_FLOOR,
                      ruin_per_trade_floor=OUTCOME_RUIN_PER_TRADE_FLOOR):
    if (not isinstance(minimum_trades, int) or isinstance(minimum_trades, bool)
            or minimum_trades <= 0):
        raise ValueError("minimum_trades must be a positive integer")
    if not isinstance(seed, int) or isinstance(seed, bool):
        raise ValueError("seed must be an integer")
    values = [dec(x) for x in r_multiples]
    if any(not value.is_finite() for value in values):
        raise ValueError("r_multiples must contain only finite numeric values")
    if len(values) < minimum_trades:
        return {"status": "INSUFFICIENT_SAMPLE", "trades": len(values),
                "minimum_required": minimum_trades}
    if (not isinstance(bootstrap_samples, int) or isinstance(bootstrap_samples, bool)
            or bootstrap_samples <= 0):
        raise ValueError("bootstrap_samples must be a positive integer")
    if (not isinstance(ruin_simulation_trades, int)
            or isinstance(ruin_simulation_trades, bool) or ruin_simulation_trades <= 0):
        raise ValueError("ruin_simulation_trades must be a positive integer")
    ruin_risk_fraction = dec(ruin_risk_fraction)
    ruin_capital_floor = dec(ruin_capital_floor)
    ruin_per_trade_floor = dec(ruin_per_trade_floor)
    if not all(value.is_finite() for value in (
        ruin_risk_fraction, ruin_capital_floor, ruin_per_trade_floor
    )):
        raise ValueError("ruin scenario parameters must be finite")
    if not Decimal(0) < ruin_risk_fraction <= Decimal(1):
        raise ValueError("ruin_risk_fraction must be in (0, 1]")
    if not Decimal(0) < ruin_capital_floor < Decimal(1):
        raise ValueError("ruin_capital_floor must be in (0, 1)")
    if not Decimal(0) < ruin_per_trade_floor < Decimal(1):
        raise ValueError("ruin_per_trade_floor must be in (0, 1)")

    wins = [x for x in values if x > 0]
    losses = [x for x in values if x < 0]
    avg = sum(values, Decimal(0)) / len(values)
    win_rate = Decimal(len(wins)) / len(values) * 100
    gross_win = sum(wins, Decimal(0))
    gross_loss = -sum(losses, Decimal(0))
    ordered = sorted(values)
    # Empirical nearest-rank lower quantile. Weight the boundary observation
    # fractionally for expected shortfall so ties do not enlarge the tail.
    tail_mass = Decimal(len(ordered)) * OUTCOME_VAR_TAIL_FRACTION
    whole = int(tail_mass)
    fraction = tail_mass - Decimal(whole)
    var_index = max(0, whole if fraction else whole - 1)
    var = ordered[var_index]
    tail_sum = sum(ordered[:whole], Decimal(0))
    if fraction:
        tail_sum += fraction * ordered[whole]
    es = tail_sum / tail_mass

    rng = random.Random(seed)
    means = []
    for _ in range(bootstrap_samples):
        sample = [values[rng.randrange(len(values))] for _ in values]
        means.append(float(sum(sample, Decimal(0)) / len(sample)))
    means.sort()
    low = means[int(OUTCOME_CONFIDENCE_INTERVAL_LOWER_FRACTION * len(means))]
    high = means[min(len(means) - 1, int(OUTCOME_CONFIDENCE_INTERVAL_UPPER_FRACTION * len(means)))]

    ruin = 0
    for _ in range(bootstrap_samples):
        capital = Decimal(1)
        for _step in range(ruin_simulation_trades):
            r = values[rng.randrange(len(values))]
            capital *= max(ruin_per_trade_floor,
                           Decimal(1) + r * ruin_risk_fraction)
            if capital < ruin_capital_floor:
                ruin += 1
                break

    return {
        "status": "RESEARCH_METRICS_ONLY",
        "trades": len(values),
        "win_rate_pct": str(win_rate),
        "expectancy_r": str(avg),
        "profit_factor": (
            str(gross_win / gross_loss) if gross_loss else
            str(Decimal("Infinity")) if gross_win else None
        ),
        "historical_var_97_5_r": str(var),
        "historical_expected_shortfall_97_5_r": str(es),
        "bootstrap_expectancy_95pct": [str(low), str(high)],
        "simulated_250_trade_ruin_probability_pct": (
            str(Decimal(ruin) / bootstrap_samples * 100)
            if ruin_simulation_trades == OUTCOME_LEGACY_COMPATIBILITY_HORIZON_TRADES else None
        ),
        "simulated_ruin_probability_pct": str(Decimal(ruin) / bootstrap_samples * 100),
        "ruin_scenario": {
            "trades": ruin_simulation_trades,
            "risk_fraction_per_trade": str(ruin_risk_fraction),
            "capital_floor": str(ruin_capital_floor),
            "per_trade_capital_floor": str(ruin_per_trade_floor),
            "assumption": "FIXED_FRACTION_IID_R_MULTIPLE_SCENARIO_NOT_REPLAY_ACCOUNT_RISK",
        },
        "bootstrap_samples": bootstrap_samples,
        "seed": seed,
        "warning": (
            "Bootstrap and ruin scenarios resample outcomes as IID. The ruin figure "
            "uses the separately stated fixed-fraction scenario, not the replay's "
            "portfolio sizing, concurrency, drawdown controls, or account state. "
            "Neither metric models serial dependence, regime shifts, gaps, slippage "
            "uncertainty or correlated positions. Research only; not a release gate."
        ),
    }
