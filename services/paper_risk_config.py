"""Single source of truth for Phase 1 paper-account and replay risk limits.

These limits mirror the production paper risk gate. Historical replay uses the
same capital and governance limits; its market-fill and cost assumptions remain
separately configurable because historical bid/ask data is unavailable.
"""
from decimal import Decimal

STARTING_CAPITAL = Decimal("100000.00")
RISK_PER_TRADE_PCT = Decimal("0.50")
DAILY_LOSS_LIMIT_PCT = Decimal("1.50")
MAX_OPEN_POSITIONS = 2
MAX_DAILY_LOSSES = 3
GLOBAL_ACTIVE_STOP_RISK_PCT = Decimal("2.50")
MAX_STOP_DISTANCE_PCT = Decimal("1.00")
MINIMUM_REWARD_RISK = Decimal("2.00")


def historical_simulation_kwargs():
    """Return replay sizing/limits aligned with the live paper Phase 1 gate."""
    return {
        "starting_equity": str(STARTING_CAPITAL),
        "risk_pct": str(RISK_PER_TRADE_PCT),
        "max_slots": MAX_OPEN_POSITIONS,
        "max_daily_losses": MAX_DAILY_LOSSES,
        "daily_loss_limit_pct": str(DAILY_LOSS_LIMIT_PCT),
    }
