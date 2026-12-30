"""Shared paper-account configuration.

Historical replay reads the configured position count from this module, while
its per-trade, daily, weekly, and drawdown policy remains replay-owned in
services.historical_replay_policy.
"""
from decimal import Decimal, InvalidOperation
import os

RISK_PER_TRADE_PCT = Decimal("2.00")
DAILY_LOSS_LIMIT_PCT = Decimal("6.00")
WEEKLY_LOSS_WARNING_PCT = Decimal("5.00")
WEEKLY_LOSS_LIMIT_PCT = Decimal("8.00")
MAX_PEAK_DRAWDOWN_PCT = Decimal(os.getenv("PAPER_MAX_PEAK_DRAWDOWN_PCT", "10.00"))
if not MAX_PEAK_DRAWDOWN_PCT.is_finite() or not Decimal("1") <= MAX_PEAK_DRAWDOWN_PCT <= Decimal("50"):
    raise RuntimeError("PAPER_MAX_PEAK_DRAWDOWN_PCT must be between 1 and 50.")
def _parse_max_open_positions(raw):
    """Parse any positive whole-number paper position limit."""
    try:
        value = int(str(raw).strip(), 10)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            "PAPER_MAX_OPEN_POSITIONS must be a positive whole number."
        ) from exc
    if value < 1:
        raise RuntimeError("PAPER_MAX_OPEN_POSITIONS must be a positive whole number.")
    return value


MAX_OPEN_POSITIONS = _parse_max_open_positions(
    os.getenv("PAPER_MAX_OPEN_POSITIONS", "2")
)
MAX_DAILY_LOSSES = 3
GLOBAL_ACTIVE_STOP_RISK_PCT = Decimal("4.00")
# Structural stops must be at least max(ATR14, 0.45% of entry) and no wider than 1.50%.
MINIMUM_STOP_DISTANCE_PCT = Decimal("0.45")
MAX_STOP_DISTANCE_PCT = Decimal("1.50")
MINIMUM_REWARD_RISK = Decimal("2.00")

# Additional adverse slippage allowance for stop-market exits, expressed as
# multiples of the observed full bid/ask spread beyond the normal exit half-spread.
# This is a conservative paper-model assumption, not a guarantee of live fills.
PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER = Decimal(
    os.getenv("PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER", "1.00")
)
if (not PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER.is_finite()
        or PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER < 0):
    raise RuntimeError("PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER must be finite and non-negative.")

# Research fill assumption only; override with HISTORICAL_SLIPPAGE_PER_SHARE in .env.
# Applied adversely per executed side. This is not a measured FYERS spread.
HISTORICAL_SLIPPAGE_PER_SHARE = Decimal(os.getenv("HISTORICAL_SLIPPAGE_PER_SHARE", "0.05"))
if not HISTORICAL_SLIPPAGE_PER_SHARE.is_finite() or HISTORICAL_SLIPPAGE_PER_SHARE < 0:
    raise RuntimeError("HISTORICAL_SLIPPAGE_PER_SHARE must be a finite non-negative rupee amount.")

# Paper MIS simulation: 4x is a hard ceiling, not a promise of broker availability.
# The paper ledger reserves at least 25% of notional as simulated margin.
MIS_MAX_LEVERAGE = Decimal("4.00")
MIS_MIN_MARGIN_PCT = Decimal("25.00")
if (not MIS_MAX_LEVERAGE.is_finite() or MIS_MAX_LEVERAGE < 1
        or not MIS_MIN_MARGIN_PCT.is_finite() or not (0 < MIS_MIN_MARGIN_PCT <= 100)
        or MIS_MIN_MARGIN_PCT != Decimal("100") / MIS_MAX_LEVERAGE):
    raise RuntimeError("MIS leverage and minimum margin reserve must be finite, valid, and mathematically consistent.")

# Margin utilization cap applies to reserved margin, not gross position notional.
CASH_UTILIZATION_CAP = Decimal("0.98")
MAX_PARTICIPATION_PCT = Decimal("2.00")


def get_starting_capital():
    """Read explicit paper capital; never substitute an application default."""
    raw = os.getenv("PAPER_STARTING_CAPITAL", "").strip()
    if not raw:
        return None
    try:
        amount = Decimal(raw)
    except InvalidOperation as exc:
        raise RuntimeError("PAPER_STARTING_CAPITAL must be a valid positive decimal amount.") from exc
    if not amount.is_finite() or amount <= 0:
        raise RuntimeError("PAPER_STARTING_CAPITAL must be a valid positive decimal amount.")
    return amount


def _required_starting_capital():
    amount = get_starting_capital()
    if amount is None:
        raise RuntimeError("Paper capital is not configured. Set PAPER_STARTING_CAPITAL in your local .env before paper sizing or historical replay.")
    return str(amount)


def historical_simulation_kwargs():
    """Return replay sizing/limits aligned with the live paper Phase 1 gate."""
    return {
        "starting_equity": _required_starting_capital(),
        "risk_pct": str(RISK_PER_TRADE_PCT),
        "max_slots": MAX_OPEN_POSITIONS,
        "max_daily_losses": MAX_DAILY_LOSSES,
        "daily_loss_limit_pct": str(DAILY_LOSS_LIMIT_PCT),
        "slippage_per_share": str(HISTORICAL_SLIPPAGE_PER_SHARE),
        "leverage_factor": str(MIS_MAX_LEVERAGE),
        "cash_utilization_cap": str(CASH_UTILIZATION_CAP),
        "max_participation_pct": str(MAX_PARTICIPATION_PCT),
    }
