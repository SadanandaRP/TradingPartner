"""Historical-only replay policy.

This module is intentionally consumed only by historical/research code.
It does not change, override, or write to live scanner or execution policy.
Values mirrored from paper_risk_config are imported read-only; historical
assumptions that cannot be observed from archived data are named explicitly.
"""
from datetime import datetime
from decimal import Decimal

from services import paper_risk_config as _paper_policy

HISTORICAL_POLICY_VERSION = "historical-replay-policy-v1"

# Strategy decision thresholds. 70 is the sensitivity-replay floor; the
# production-equivalent baseline remains 75 pending intraday regime parity.
BASELINE_SCORE_THRESHOLD = 75
SENSITIVITY_SCORE_THRESHOLDS = (70, 75, 80, 82)
DAILY_REGIME_PROXY_CHANGE_PCT = Decimal("1.5")

# Explicit research assumptions, not observed historical market data.
HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT = Decimal("0.05")

# Replay data sufficiency and warm-up requirements.
REQUIRED_PRIOR_DAILY_SESSIONS = 21
ADR_LOOKBACK_SESSIONS = 14
TURNOVER_LOOKBACK_SESSIONS = 20
TIME_OF_DAY_RVOL_SESSIONS = 20
INDICATOR_WARMUP_5M_BARS = 40
SESSION_WARMUP_5M_BARS = 5
MINIMUM_15M_CONTEXT_BARS = 30
MINIMUM_BREADTH_OBSERVATIONS = 20
HISTORY_REQUEST_CALENDAR_DAYS = 72
EVALUATION_SESSION_COUNT = 20
DAILY_HISTORY_PROVIDER_DAYS = 35
INTRADAY_HISTORY_PROVIDER_DAYS = 36
FIVE_MINUTE_BARS_PER_15M = 3

# Historical simulator guardrails and explicitly disclosed approximation.
MAX_HISTORICAL_RISK_FRACTION = Decimal("0.05")
MAX_HISTORICAL_DAILY_LOSS_FRACTION = Decimal("0.10")
RESIDUAL_STOP_RISK_FALLBACK_R = Decimal("0.35")
ENTRY_WINDOWS = (
    (datetime.strptime("09:45", "%H:%M").time(), datetime.strptime("11:30", "%H:%M").time()),
    (datetime.strptime("13:30", "%H:%M").time(), datetime.strptime("14:45", "%H:%M").time()),
)
EOD_CUTOFF = datetime.strptime("15:12", "%H:%M").time()


def historical_simulation_kwargs():
    """Return a fresh copy of the read-only paper-risk values for replay."""
    return dict(_paper_policy.historical_simulation_kwargs())


def historical_policy_snapshot():
    """JSON-safe record of all policy and approximation values used by replay."""
    return {
        "version": HISTORICAL_POLICY_VERSION,
        "baseline_score_threshold": BASELINE_SCORE_THRESHOLD,
        "sensitivity_score_thresholds": list(SENSITIVITY_SCORE_THRESHOLDS),
        "daily_regime_proxy_change_pct": str(DAILY_REGIME_PROXY_CHANGE_PCT),
        "spread_assumption_pct": None,
        "spread_is_observed": False,
        "spread_handling": "UNKNOWN_NEUTRAL_SCORE_ONE_TICK_OBSTACLE_BUFFER",
        "slippage_per_share_default_rupees": str(HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT),
        "required_prior_daily_sessions": REQUIRED_PRIOR_DAILY_SESSIONS,
        "adr_lookback_sessions": ADR_LOOKBACK_SESSIONS,
        "turnover_lookback_sessions": TURNOVER_LOOKBACK_SESSIONS,
        "time_of_day_rvol_sessions": TIME_OF_DAY_RVOL_SESSIONS,
        "indicator_warmup_5m_bars": INDICATOR_WARMUP_5M_BARS,
        "session_warmup_5m_bars": SESSION_WARMUP_5M_BARS,
        "minimum_15m_context_bars": MINIMUM_15M_CONTEXT_BARS,
        "minimum_breadth_observations": MINIMUM_BREADTH_OBSERVATIONS,
        "history_request_calendar_days": HISTORY_REQUEST_CALENDAR_DAYS,
        "evaluation_session_count": EVALUATION_SESSION_COUNT,
        "daily_history_provider_days": DAILY_HISTORY_PROVIDER_DAYS,
        "intraday_history_provider_days": INTRADAY_HISTORY_PROVIDER_DAYS,
        "five_minute_bars_per_15m": FIVE_MINUTE_BARS_PER_15M,
        "simulator_risk_policy_source": "services.paper_risk_config (read-only)",
        "entry_windows_ist": [["09:45", "11:30"], ["13:30", "14:45"]],
        "eod_cutoff_ist": "15:12",
        "residual_stop_risk_fallback_r": str(RESIDUAL_STOP_RISK_FALLBACK_R),
        "risk_configuration": _paper_policy.historical_simulation_kwargs(),
        "weekly_loss_warning_pct": str(_paper_policy.WEEKLY_LOSS_WARNING_PCT),
        "weekly_loss_limit_pct": str(_paper_policy.WEEKLY_LOSS_LIMIT_PCT),
        "max_peak_drawdown_pct": str(_paper_policy.MAX_PEAK_DRAWDOWN_PCT),
        "max_daily_losses": _paper_policy.MAX_DAILY_LOSSES,
        "minimum_reward_risk": str(_paper_policy.MINIMUM_REWARD_RISK),
        "minimum_stop_distance_pct": str(_paper_policy.MINIMUM_STOP_DISTANCE_PCT),
        "maximum_stop_distance_pct": str(_paper_policy.MAX_STOP_DISTANCE_PCT),
        "global_active_stop_risk_pct": str(_paper_policy.GLOBAL_ACTIVE_STOP_RISK_PCT),
    }
