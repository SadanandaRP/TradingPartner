"""Historical-only replay policy.

This module is intentionally consumed only by historical/research code.
It does not change, override, or write to live scanner or execution policy.
Historical risk and execution assumptions are replay-owned; the configured
paper position count is the sole shared sizing input. Unobservable market
inputs are named explicitly.
"""
from datetime import datetime
from decimal import Decimal, InvalidOperation
import os

from services.paper_risk_config import MAX_OPEN_POSITIONS as CONFIGURED_MAX_OPEN_POSITIONS

# Historical-only risk policy. Position-dependent portfolio limits scale from
# the original two-position baseline; per-trade and daily controls stay fixed.
HISTORICAL_STARTING_CAPITAL_ENV = "PAPER_STARTING_CAPITAL"
HISTORICAL_RISK_PER_TRADE_PCT = Decimal("2.00")
HISTORICAL_DAILY_LOSS_LIMIT_PCT = Decimal("6.00")
HISTORICAL_BASELINE_POSITION_COUNT = 2
HISTORICAL_BASELINE_WEEKLY_LOSS_WARNING_PCT = Decimal("5.00")
HISTORICAL_BASELINE_WEEKLY_LOSS_LIMIT_PCT = Decimal("8.00")
HISTORICAL_BASELINE_MAX_PEAK_DRAWDOWN_PCT = Decimal("10.00")


def _scale_position_dependent_pct(baseline_pct, position_count):
    """Scale a portfolio limit from the two-position policy baseline."""
    if (isinstance(position_count, bool) or not isinstance(position_count, int)
            or position_count < 1):
        raise ValueError("position_count must be a positive whole number")
    return (
        baseline_pct * Decimal(position_count)
        / Decimal(HISTORICAL_BASELINE_POSITION_COUNT)
    )


HISTORICAL_MAX_OPEN_POSITIONS = CONFIGURED_MAX_OPEN_POSITIONS


def historical_position_scaled_risk_limits(position_count=None):
    """Return internally consistent portfolio limits for the effective slot count."""
    if position_count is None:
        position_count = HISTORICAL_MAX_OPEN_POSITIONS
    if (isinstance(position_count, bool) or not isinstance(position_count, int)
            or position_count < 1):
        raise ValueError("position_count must be a positive whole number")
    scale = Decimal(position_count) / Decimal(HISTORICAL_BASELINE_POSITION_COUNT)
    return {
        "position_count": position_count,
        "position_count_scale": scale,
        "global_active_stop_risk_pct": (
            HISTORICAL_RISK_PER_TRADE_PCT * Decimal(position_count)
        ),
        "weekly_loss_warning_pct": _scale_position_dependent_pct(
            HISTORICAL_BASELINE_WEEKLY_LOSS_WARNING_PCT, position_count
        ),
        "weekly_loss_limit_pct": _scale_position_dependent_pct(
            HISTORICAL_BASELINE_WEEKLY_LOSS_LIMIT_PCT, position_count
        ),
        "max_peak_drawdown_pct": _scale_position_dependent_pct(
            HISTORICAL_BASELINE_MAX_PEAK_DRAWDOWN_PCT, position_count
        ),
    }


_CONFIGURED_POSITION_RISK_LIMITS = historical_position_scaled_risk_limits()
HISTORICAL_POSITION_COUNT_SCALE = _CONFIGURED_POSITION_RISK_LIMITS["position_count_scale"]
HISTORICAL_WEEKLY_LOSS_WARNING_PCT = _CONFIGURED_POSITION_RISK_LIMITS["weekly_loss_warning_pct"]
HISTORICAL_WEEKLY_LOSS_LIMIT_PCT = _CONFIGURED_POSITION_RISK_LIMITS["weekly_loss_limit_pct"]
HISTORICAL_MAX_PEAK_DRAWDOWN_PCT = _CONFIGURED_POSITION_RISK_LIMITS["max_peak_drawdown_pct"]
HISTORICAL_MAX_DAILY_LOSSES = 3
HISTORICAL_GLOBAL_ACTIVE_STOP_RISK_PCT = _CONFIGURED_POSITION_RISK_LIMITS["global_active_stop_risk_pct"]
del _CONFIGURED_POSITION_RISK_LIMITS
HISTORICAL_MINIMUM_STOP_DISTANCE_PCT = Decimal("0.30")
HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT = Decimal("1.50")
HISTORICAL_MIS_MAX_LEVERAGE = Decimal("4.00")
HISTORICAL_CASH_UTILIZATION_CAP = Decimal("0.98")
HISTORICAL_MAX_PARTICIPATION_PCT = Decimal("2.00")
HISTORICAL_MINIMUM_RISK_UTILIZATION_PCT = Decimal("20.00")

# Explicit research assumption, not an observed historical market-data measure.
HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT = Decimal("0.05")
HISTORICAL_SLIPPAGE_PER_SHARE_ENV = "HISTORICAL_SLIPPAGE_PER_SHARE"


def get_historical_slippage_per_share():
    """Return the validated replay slippage assumption, with its documented default."""
    raw = os.getenv(
        HISTORICAL_SLIPPAGE_PER_SHARE_ENV,
        str(HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT),
    ).strip()
    try:
        amount = Decimal(raw)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise RuntimeError(
            f"{HISTORICAL_SLIPPAGE_PER_SHARE_ENV} must be a finite non-negative rupee amount."
        ) from exc
    if not amount.is_finite() or amount < 0:
        raise RuntimeError(
            f"{HISTORICAL_SLIPPAGE_PER_SHARE_ENV} must be a finite non-negative rupee amount."
        )
    return amount


def get_historical_starting_capital():
    raw = os.getenv(HISTORICAL_STARTING_CAPITAL_ENV, "").strip()
    if not raw:
        raise RuntimeError("Historical replay capital is not configured. Set PAPER_STARTING_CAPITAL.")
    try:
        amount = Decimal(raw)
    except InvalidOperation as exc:
        raise RuntimeError("Historical replay capital must be a valid positive decimal.") from exc
    if not amount.is_finite() or amount <= 0:
        raise RuntimeError("Historical replay capital must be a valid positive decimal.")
    return amount

HISTORICAL_POLICY_VERSION = "historical-replay-two-stage-adaptive-regime-orb-session-chop-policy-v57"

# Strategy decision thresholds are directional and regime-specific.
# BASELINE_SCORE_THRESHOLD remains the generic/default score floor and
# score-only diagnostic reference; regime-specific baseline selection uses this map.
BASELINE_SCORE_THRESHOLD = 75
WEAK_REGIME_SCORE_THRESHOLD = 82
HISTORICAL_STRONG_BULLISH_SCORE_THRESHOLD = 75
HISTORICAL_STRONG_BEARISH_SCORE_THRESHOLD = 75
HISTORICAL_WEAK_BEARISH_SCORE_THRESHOLD = 82
HISTORICAL_REGIME_SCORE_THRESHOLDS = {
    "STRONG_BULLISH": HISTORICAL_STRONG_BULLISH_SCORE_THRESHOLD,
    "WEAK_BULLISH": WEAK_REGIME_SCORE_THRESHOLD,
    "STRONG_BEARISH": HISTORICAL_STRONG_BEARISH_SCORE_THRESHOLD,
    "WEAK_BEARISH": HISTORICAL_WEAK_BEARISH_SCORE_THRESHOLD,
}
HISTORICAL_SCORE_POLICY_LABEL = (
    f"LONG_STRONG_BULLISH_{HISTORICAL_STRONG_BULLISH_SCORE_THRESHOLD}_"
    f"WEAK_BULLISH_{WEAK_REGIME_SCORE_THRESHOLD};"
    f"SHORT_STRONG_BEARISH_{HISTORICAL_STRONG_BEARISH_SCORE_THRESHOLD}_"
    f"WEAK_BEARISH_{HISTORICAL_WEAK_BEARISH_SCORE_THRESHOLD}"
)
SENSITIVITY_SCORE_THRESHOLDS = (70, 75, 80, 82)


def historical_score_threshold_for_regime(regime):
    """Return the historical score floor for a confirmed directional regime."""
    normalized = str(regime or "").strip().upper()
    try:
        return HISTORICAL_REGIME_SCORE_THRESHOLDS[normalized]
    except KeyError as exc:
        raise ValueError(
            f"No historical score threshold is defined for regime {normalized!r}."
        ) from exc
DAILY_REGIME_PROXY_CHANGE_PCT = Decimal("1.5")
HISTORICAL_BULLISH_ALLOWED_DAILY_REGIMES = ("BULLISH_DAILY_PROXY", "SIDEWAYS_DAILY_PROXY")
HISTORICAL_BULLISH_DAILY_REGIME_GATE_POLICY = "ALL_BULLISH_REGIMES_ALLOW_BULLISH_OR_SIDEWAYS_REJECT_BEARISH_FAIL_CLOSED_UNAVAILABLE"
# Backward-compatible aliases for older saved reports and consumers.
HISTORICAL_WEAK_BULLISH_ALLOWED_DAILY_REGIMES = HISTORICAL_BULLISH_ALLOWED_DAILY_REGIMES
HISTORICAL_WEAK_BULLISH_DAILY_REGIME_GATE_POLICY = HISTORICAL_BULLISH_DAILY_REGIME_GATE_POLICY

# Replay data sufficiency and warm-up requirements.
REQUIRED_PRIOR_DAILY_SESSIONS = 21
ADR_LOOKBACK_SESSIONS = 14
MISSED_AUDIT_DAILY_CONTEXT_SESSIONS = 20
MISSED_AUDIT_INTRADAY_HISTORY_DAYS = 20
MISSED_AUDIT_SPECIAL_SESSION_ENTRY_BUFFER_MINUTES = 15
MISSED_AUDIT_NEARBY_SCAN_TOLERANCE_SECONDS = 600
MISSED_AUDIT_NEUTRAL_CONTEXT_SCORE = 50
MISSED_AUDIT_SHUTDOWN_POLL_ATTEMPTS = 51
MISSED_AUDIT_SHUTDOWN_POLL_INTERVAL_SECONDS = 0.1
TURNOVER_LOOKBACK_SESSIONS = 20
TIME_OF_DAY_RVOL_SESSIONS = 20
INDICATOR_WARMUP_5M_BARS = 40
STRATEGY_EMA_PERIOD = 20
STRATEGY_ATR_PERIOD = 14
STRATEGY_ADX_PERIOD = 14
STRATEGY_RVOL_PERIOD = 20

# Historical setup rules. These are replay-owned and must not be inherited from
# mutable live scanner/strategy helpers.
HISTORICAL_IMPULSE_BAR_COUNTS = (3, 4, 5)
HISTORICAL_PULLBACK_BAR_COUNTS = (1, 2, 3, 4)
HISTORICAL_MINIMUM_ADX_15M = Decimal("25")
HISTORICAL_ADX_CONFIRMATION_BARS = 2
HISTORICAL_ADX_REJECT_CONSECUTIVE_DECLINES = True
HISTORICAL_VWAP_CHOP_LOOKBACK_BARS = 12
HISTORICAL_VWAP_CHOP_MINIMUM_WINDOW_BARS = 6
HISTORICAL_VWAP_CHOP_REQUIRE_COMPLETE_WINDOW = True
HISTORICAL_VWAP_CHOP_MAX_CROSSINGS = 2
HISTORICAL_LONG_PULLBACK_REJECTION_CLOSE_LOCATION_MINIMUM = Decimal("0.50")
HISTORICAL_LONG_PULLBACK_REJECTION_LOWER_WICK_BODY_MINIMUM = Decimal("0.50")
HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT = Decimal("0.37")
HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT = Decimal("0.23")
HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT = Decimal("0.50")
# Backward-compatible alias for the LONG minimum used by older diagnostics.
HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT = HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT
HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE = Decimal("0.85")
HISTORICAL_MINIMUM_STOP_DISTANCE_ATR_MULTIPLE = Decimal("1.00")
HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION = Decimal("0.65")
HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM = Decimal("0.70")
HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM = Decimal("0.30")
HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR = Decimal("2.20")
HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR = Decimal("1.35")
HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR = Decimal("1.35")
# Direction-specific impulse-quality confirmation, used by historical replay only.
HISTORICAL_LONG_IMPULSE_MIN_BULLISH_CANDLES = 2
HISTORICAL_LONG_IMPULSE_MAX_COUNTER_BODY_RATIO = Decimal("0.50")
HISTORICAL_LONG_IMPULSE_CLOSE_LOCATION_MINIMUM = Decimal("0.60")
HISTORICAL_LONG_STRUCTURE_MINIMUM_HIGHER_TRANSITION_FRACTION = Decimal("0.50")
HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES = 2
HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO = Decimal("0.50")
HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM = Decimal("0.40")
HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION = Decimal("0.50")
HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM = Decimal("0.50")
HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM = Decimal("0.50")
HISTORICAL_TRIGGER_VWAP_SLOPE_LOOKBACK_BARS = 3

# Historical score rules are frozen separately from the live strategy engine.
HISTORICAL_SCORE_WEIGHTS = (
    ("adx_momentum", 25),
    ("dual_relative_strength", 25),
    ("time_of_day_rvol", 20),
    ("golden_retracement", 15),
    ("candle_conviction_spread", 15),
)
HISTORICAL_SCORE_COMPONENT_MINIMUM = Decimal("0")
HISTORICAL_SCORE_COMPONENT_MAXIMUM = Decimal("100")
HISTORICAL_SCORE_VALIDATION_TOLERANCE = Decimal("0.00000001")
# Preserve the 95-point ADX component at the entry floor while spreading
# differentiation across ADX 25..30 instead of saturating at ADX 26.
HISTORICAL_ADX_SCORE_BASE = Decimal("95")
HISTORICAL_ADX_SCORE_ANCHOR = Decimal("25")
HISTORICAL_ADX_SCORE_POINTS_PER_UNIT = Decimal("1")
HISTORICAL_RVOL_SCORE_NORMALIZER = Decimal("1.3")
HISTORICAL_PULLBACK_SCORE_CENTER = Decimal("0.425")
HISTORICAL_PULLBACK_SCORE_SCALE = Decimal("400")
HISTORICAL_CANDLE_BODY_SCORE_FULL_SCALE_FRACTION = Decimal("0.75")
HISTORICAL_CANDLE_LONG_CLOSE_SCORE_ANCHOR = Decimal("0.70")
HISTORICAL_CANDLE_SHORT_CLOSE_SCORE_ANCHOR = Decimal("0.30")
HISTORICAL_CANDLE_CLOSE_SCORE_RANGE = Decimal("0.30")
HISTORICAL_CANDLE_BODY_SCORE_WEIGHT = Decimal("0.40")
HISTORICAL_CANDLE_CLOSE_SCORE_WEIGHT = Decimal("0.30")
HISTORICAL_CANDLE_SPREAD_SCORE_WEIGHT = Decimal("0.30")
HISTORICAL_UNKNOWN_SPREAD_NEUTRAL_SCORE = Decimal("50")
HISTORICAL_SPREAD_SCORE_BASE = Decimal("100")
INDICATOR_PARITY_ABSOLUTE_TOLERANCE = Decimal("0.00000001")
INDICATOR_PARITY_RELATIVE_TOLERANCE = Decimal("0.0000000001")
SESSION_WARMUP_5M_BARS = 5
MINIMUM_15M_CONTEXT_BARS = 30
MINIMUM_BREADTH_OBSERVATIONS = 20
# Historical breadth must represent most of the configured constituent universe.
HISTORICAL_MINIMUM_BREADTH_COVERAGE_PCT = Decimal("80.00")
# Avoid accepting near-ties as directional control in the historical market regime.
HISTORICAL_MINIMUM_DI_DOMINANCE_PCT = Decimal("5.00")

# Two-stage adaptive market and stock regime filters (historical replay only).
HISTORICAL_INDEX_MINIMUM_ADX_5M = Decimal("20")
HISTORICAL_INDEX_MINIMUM_ATR_5M_POINTS = Decimal("12.0")
HISTORICAL_INDEX_ATR_SMA_LOOKBACK = 50
HISTORICAL_INDEX_ATR_ADAPTIVE_MULTIPLE = Decimal("0.85")
HISTORICAL_INDEX_MINIMUM_ER10 = Decimal("0.35")
HISTORICAL_INDEX_MAX_VWAP_CROSSES = 3
HISTORICAL_INDEX_VWAP_CROSS_START_MINUTES = 9 * 60 + 45
HISTORICAL_STOCK_MINIMUM_NATR_PCT = Decimal("0.12")
HISTORICAL_STOCK_NATR_MEDIAN_SESSIONS = 20
HISTORICAL_STOCK_NATR_ADAPTIVE_MULTIPLE = Decimal("0.85")
HISTORICAL_STOCK_MINIMUM_RVOL20 = Decimal("1.25")
HISTORICAL_STOCK_MINIMUM_ADX_5M = Decimal("22")
HISTORICAL_STOCK_MINIMUM_ER10 = Decimal("0.35")
HISTORICAL_STOCK_MAX_VWAP_CLOSE_CROSSES = 3
HISTORICAL_STOCK_VWAP_CROSS_START_MINUTES = 9 * 60 + 30
HISTORICAL_STOCK_EMA_SLOPE_LOOKBACK_BARS = 3
HISTORICAL_STOCK_ORB_BARS = 3
HISTORICAL_CIRCUIT_PROTECTION_STATUS = "NOT_EVALUATED"
HISTORICAL_CIRCUIT_PROTECTION_REASON = "HISTORICAL_CIRCUIT_LIMIT_DATA_UNAVAILABLE"
# Operator-selectable replay windows. Intraday requests stay below FYERS' 100-day
# minute-resolution request cap; daily requests stay below its 366-day cap.
DEFAULT_HISTORICAL_REPLAY_PERIOD = "12M"
HISTORICAL_REPLAY_PERIOD_MONTHS = {"12M": 12}
DAILY_HISTORY_WARMUP_CALENDAR_DAYS = 60
INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS = 60
FYERS_INTRADAY_REQUEST_MAX_CALENDAR_DAYS = 98
FYERS_DAILY_REQUEST_MAX_CALENDAR_DAYS = 364
HISTORY_REQUEST_CALENDAR_DAYS = 72  # legacy default-window compatibility
EVALUATION_SESSION_COUNT = 20
DAILY_HISTORY_PROVIDER_DAYS = 35  # legacy default-window compatibility
INTRADAY_HISTORY_PROVIDER_DAYS = 36  # legacy default-window compatibility
FIVE_MINUTE_BARS_PER_15M = 3
FIVE_MINUTE_INTERVAL_MINUTES = 5
FIVE_MINUTE_INTERVAL_SECONDS = 300
FIFTEEN_MINUTE_INTERVAL_SECONDS = 900
FIFTEEN_MINUTE_COMPLETION_OFFSET_SECONDS = 600
REGIME_CONFIRMATION_BARS = 2
RELATIVE_STRENGTH_LONG_LOOKBACK = 20
RELATIVE_STRENGTH_SHORT_LOOKBACK = 5
HISTORICAL_RELATIVE_STRENGTH_SCORE_BASE = Decimal("50")
HISTORICAL_RELATIVE_STRENGTH_SCORE_POINTS_PER_PERCENT = Decimal("8")
PROGRESS_BAR_REPORT_INTERVAL = 25
COVERAGE_GAP_SAMPLE_LIMIT = 20
MINIMUM_OUTCOME_SAMPLE_TRADES = 30
MINIMUM_SENSITIVITY_COMPARISON_TRADES = 10
OUTCOME_BOOTSTRAP_SAMPLES = 1000
OUTCOME_BOOTSTRAP_SEED = 1729
OUTCOME_CONFIDENCE_INTERVAL_LOWER_FRACTION = Decimal("0.025")
OUTCOME_CONFIDENCE_INTERVAL_UPPER_FRACTION = Decimal("0.975")
OUTCOME_VAR_TAIL_FRACTION = Decimal("0.025")
OUTCOME_LEGACY_COMPATIBILITY_HORIZON_TRADES = 250
OUTCOME_RUIN_SIMULATION_TRADES = 250
OUTCOME_RUIN_RISK_FRACTION = Decimal("0.005")
OUTCOME_RUIN_CAPITAL_FLOOR = Decimal("0.10")
OUTCOME_RUIN_PER_TRADE_FLOOR = Decimal("0.000001")
OUTCOME_TIME_BUCKET_MINUTES = 30
RISK_ADJUSTED_ANNUAL_TRADING_SESSIONS = 252
MINIMUM_RISK_ADJUSTED_DAILY_OBSERVATIONS = 30
PRICE_ONLY_DIAGNOSTIC_FIXED_COST_PER_TRADE = Decimal("0")
# Deprecated compatibility alias. The value is a per-trade fixed amount, not a per-share rate.
PRICE_ONLY_DIAGNOSTIC_COSTS_PER_SHARE = PRICE_ONLY_DIAGNOSTIC_FIXED_COST_PER_TRADE
NSE_REGULAR_SESSION_OPEN_MINUTES = 9 * 60 + 15
NSE_REGULAR_SESSION_CLOSE_MINUTES = 15 * 60 + 30
MINIMUM_WALK_FORWARD_TRADES = 150
WALK_FORWARD_FOLDS = 3
WALK_FORWARD_MIN_FOLDS = 2
WALK_FORWARD_MAX_FOLDS = 5
WALK_FORWARD_MINIMUM_TRADES_PER_FOLD = 30
WALK_FORWARD_MINIMUM_HOLDOUT_TRADES = 30
WALK_FORWARD_FOLD_BOOTSTRAP_SAMPLES = 500
WALK_FORWARD_HOLDOUT_BOOTSTRAP_SAMPLES = 1000
WALK_FORWARD_HOLDOUT_FRACTION = Decimal("0.20")
WALK_FORWARD_EMBARGO_TRADES = 5
MINIMUM_HOLDOUT_FRACTION = Decimal("0.10")
MAXIMUM_HOLDOUT_FRACTION = Decimal("0.40")
R_MULTIPLE_DIVISION_EPSILON = Decimal("0.000000001")
DISCOVERY_SCORE_QUANTIZATION = Decimal("0.01")
MINIMUM_DISCOVERY_DEVELOPMENT_TRADES = 5
MINIMUM_DISCOVERY_VALIDATION_TRADES = 20
MINIMUM_DISCOVERY_HOLDOUT_TRADES = 20

# Independent-discovery search space. These are research candidates, not live rules.
DISCOVERY_EMA_FAST_PERIOD = 9
DISCOVERY_EMA_SLOW_PERIOD = 21
DISCOVERY_EMA_TREND_PERIOD = 50
DISCOVERY_RSI_PERIOD = 14
DISCOVERY_ADX_PERIOD = 14
DISCOVERY_ATR_PERIOD = 14
DISCOVERY_RVOL_PERIOD = 20
DISCOVERY_OPENING_RANGE_BARS = 3
DISCOVERY_MINIMUM_HISTORY_BARS = 51
DISCOVERY_MINIMUM_SERIES_BARS = 80
DISCOVERY_MINIMUM_SESSIONS = 15
DISCOVERY_ADX_FLOORS = (16, 20, 24)
DISCOVERY_DONCHIAN_CONFIGS = ((12, 1.2), (20, 1.5))
DISCOVERY_RVOL_FLOORS = (1.0, 1.3)
DISCOVERY_RSI_LEVELS = (25, 30, 35)
DISCOVERY_STOP_ATR_MULTIPLE = Decimal("1.2")
DISCOVERY_MINIMUM_STOP_PCT = Decimal("0.45")
DISCOVERY_MAXIMUM_STOP_PCT = Decimal("1.5")
DISCOVERY_DEVELOPMENT_FRACTION = Decimal("0.60")
DISCOVERY_VALIDATION_END_FRACTION = Decimal("0.80")
DISCOVERY_DEFAULT_ADX_FLOOR = 16
DISCOVERY_RSI_TREND_LONG_MIN = Decimal("50")
DISCOVERY_RSI_TREND_SHORT_MAX = Decimal("50")
DISCOVERY_RSI_VWAP_LONG_MIN = Decimal("48")
DISCOVERY_RSI_VWAP_SHORT_MAX = Decimal("52")
DISCOVERY_RSI_SCALE_MAX = Decimal("100")
DISCOVERY_SPECIAL_SESSION_BUFFER_MINUTES = 15
DISCOVERY_SCORE_BASE = Decimal("50")
DISCOVERY_SCORE_MAX = Decimal("100")
DISCOVERY_EMA_ADX_CAP = Decimal("20")
DISCOVERY_EMA_ADX_SCALE = Decimal("0.8")
DISCOVERY_EMA_ALIGNMENT_CAP = Decimal("15")
DISCOVERY_EMA_ALIGNMENT_SCALE = Decimal("20")
DISCOVERY_EMA_RSI_CAP = Decimal("10")
DISCOVERY_EMA_RSI_SCALE = Decimal("0.5")
DISCOVERY_DONCHIAN_EXTENSION_CAP = Decimal("20")
DISCOVERY_DONCHIAN_EXTENSION_SCALE = Decimal("20")
DISCOVERY_DONCHIAN_RVOL_CAP = Decimal("15")
DISCOVERY_DONCHIAN_RVOL_SCALE = Decimal("7")
DISCOVERY_DONCHIAN_ADX_CAP = Decimal("10")
DISCOVERY_DONCHIAN_ADX_SCALE = Decimal("0.35")
DISCOVERY_VWAP_RECLAIM_CAP = Decimal("20")
DISCOVERY_VWAP_RECLAIM_SCALE = Decimal("20")
DISCOVERY_VWAP_RVOL_CAP = Decimal("15")
DISCOVERY_VWAP_RVOL_SCALE = Decimal("8")
DISCOVERY_VWAP_ALIGNMENT_CAP = Decimal("10")
DISCOVERY_VWAP_ALIGNMENT_SCALE = Decimal("15")
DISCOVERY_RSI_REVERSAL_CAP = Decimal("25")
DISCOVERY_RSI_REVERSAL_SCALE = Decimal("1.5")
DISCOVERY_RSI_PENETRATION_CAP = Decimal("15")
DISCOVERY_RSI_PENETRATION_SCALE = Decimal("0.75")
DISCOVERY_OPENING_EXTENSION_CAP = Decimal("25")
DISCOVERY_OPENING_EXTENSION_SCALE = Decimal("25")
DISCOVERY_OPENING_RVOL_CAP = Decimal("15")
DISCOVERY_OPENING_RVOL_SCALE = Decimal("8")

# Historical simulator guardrails and explicitly disclosed approximation.
MAX_HISTORICAL_RISK_FRACTION = Decimal("0.05")
MAX_HISTORICAL_DAILY_LOSS_FRACTION = Decimal("0.10")
RESIDUAL_STOP_RISK_FALLBACK_R = Decimal("0.35")

# Historical-only hybrid trailing policy. These values are research parameters,
# not validated profitability claims and do not affect paper/live execution.
HISTORICAL_BREAKEVEN_TRIGGER_R = Decimal("0.85")
HISTORICAL_ATR_TRAIL_ACTIVATION_R = Decimal("1.50")
# Every eligible historical entry has ADX14 >= 25, so one ATR multiplier
# applies consistently to all new positions under this entry policy.
HISTORICAL_ATR_TRAIL_MULTIPLIER = Decimal("2.50")

# Historical-side ratchet granularity prevents tiny stop churn.
TRAILING_STOP_MINIMUM_IMPROVEMENT_R = Decimal("0.25")
TRAILING_STOP_MINIMUM_IMPROVEMENT_ABS = Decimal("0.15")

# Historical replay pauses entries after three consecutive losses within one NSE session.
# This historical-only scope intentionally does not change the live paper broker.
MAX_CONSECUTIVE_LOSSES = 3
ENTRY_WINDOWS = (
    (datetime.strptime("09:45", "%H:%M").time(), datetime.strptime("14:45", "%H:%M").time()),
)
# Deliberate morning-only counterfactual; it differs from the 14:45 baseline.
ENTRY_WINDOW_COUNTERFACTUAL = (
    (datetime.strptime("09:45", "%H:%M").time(), datetime.strptime("11:30", "%H:%M").time()),
)
EOD_CUTOFF = datetime.strptime("15:12", "%H:%M").time()


def historical_simulation_kwargs():
    """Return replay-owned limits using the configured paper position count."""
    return {
        "starting_equity": str(get_historical_starting_capital()),
        "risk_pct": str(HISTORICAL_RISK_PER_TRADE_PCT),
        "max_slots": HISTORICAL_MAX_OPEN_POSITIONS,
        "max_daily_losses": HISTORICAL_MAX_DAILY_LOSSES,
        "daily_loss_limit_pct": str(HISTORICAL_DAILY_LOSS_LIMIT_PCT),
        "slippage_per_share": str(get_historical_slippage_per_share()),
        "leverage_factor": str(HISTORICAL_MIS_MAX_LEVERAGE),
        "cash_utilization_cap": str(HISTORICAL_CASH_UTILIZATION_CAP),
        "max_participation_pct": str(HISTORICAL_MAX_PARTICIPATION_PCT),
    }


def historical_policy_snapshot():
    """JSON-safe record of all policy and approximation values used by replay."""
    return {
        "version": HISTORICAL_POLICY_VERSION,
        "baseline_score_threshold": BASELINE_SCORE_THRESHOLD,
        "strong_bullish_score_threshold": HISTORICAL_STRONG_BULLISH_SCORE_THRESHOLD,
        "weak_regime_score_threshold": WEAK_REGIME_SCORE_THRESHOLD,
        "strong_bearish_score_threshold": HISTORICAL_STRONG_BEARISH_SCORE_THRESHOLD,
        "weak_bearish_score_threshold": HISTORICAL_WEAK_BEARISH_SCORE_THRESHOLD,
        "regime_score_thresholds": dict(HISTORICAL_REGIME_SCORE_THRESHOLDS),
        "score_policy_label": HISTORICAL_SCORE_POLICY_LABEL,
        "sensitivity_score_thresholds": list(SENSITIVITY_SCORE_THRESHOLDS),
        "daily_regime_proxy_change_pct": str(DAILY_REGIME_PROXY_CHANGE_PCT),
        "daily_regime_proxy_method": "20_COMPLETED_NSE_SESSION_CLOSE_TO_CLOSE_RETURN",
        "bullish_daily_regime_gate": HISTORICAL_BULLISH_DAILY_REGIME_GATE_POLICY,
        "bullish_allowed_daily_regimes": list(HISTORICAL_BULLISH_ALLOWED_DAILY_REGIMES),
        "weak_bullish_daily_regime_gate": HISTORICAL_BULLISH_DAILY_REGIME_GATE_POLICY,
        "weak_bullish_allowed_daily_regimes": list(HISTORICAL_BULLISH_ALLOWED_DAILY_REGIMES),
        "market_regime_quality": {
            "minimum_breadth_observations": MINIMUM_BREADTH_OBSERVATIONS,
            "minimum_breadth_coverage_pct": str(HISTORICAL_MINIMUM_BREADTH_COVERAGE_PCT),
            "breadth_requires_prior_close_and_session_open_alignment": True,
            "minimum_di_dominance_pct_of_plus_di_minus_di_sum": str(HISTORICAL_MINIMUM_DI_DOMINANCE_PCT),
            "bullish_requires_nifty_close_above_15m_ema20": True,
            "bearish_requires_nifty_close_below_15m_ema20": True,
            "ema20_slope_must_be_strictly_directional": True,
            "reject_index_adx_consecutive_declines_over_latest_three_completed_15m_bars": True,
        },
        "minimum_risk_utilization_pct": str(HISTORICAL_MINIMUM_RISK_UTILIZATION_PCT),
        "risk_utilization_basis": "FINAL_COST_INCLUSIVE_STOP_RISK_AFTER_RISK_MARGIN_AND_PARTICIPATION_QUANTITY_CAPS_DIVIDED_BY_PER_TRADE_RISK_BUDGET",
        "risk_utilization_rejection_rule": "REJECT_BELOW_20_PERCENT; EXACTLY_20_PERCENT_PASSES; NEVER_INCREASE_QUANTITY_TO_MEET_FLOOR",
        "entry_windows_ist": [[start.strftime("%H:%M"), end.strftime("%H:%M")] for start, end in ENTRY_WINDOWS],
        "entry_window_counterfactual_ist": [[start.strftime("%H:%M"), end.strftime("%H:%M")] for start, end in ENTRY_WINDOW_COUNTERFACTUAL],
        "trailing_stop_activation_policy": "COST_AWARE_BREAKEVEN_THEN_SINGLE_2_50_ATR_CHANDELIER_FOR_ADX_25_PLUS_EFFECTIVE_FROM_NEXT_COMPLETED_5M_BAR",
        "breakeven_trigger_close_net_r": str(HISTORICAL_BREAKEVEN_TRIGGER_R),
        "atr_trail_activation_net_peak_r": str(HISTORICAL_ATR_TRAIL_ACTIVATION_R),
        "atr_trail_period": STRATEGY_ATR_PERIOD,
        "atr_trail_history_scope": "WARMUP_PLUS_EVALUATION_CANDLES_EVALUATION_ONLY_PORTFOLIO_TIMELINE",
        "atr_trail_multiplier_adx_source": "ENTRY_SIGNAL_15M_ADX",
        "atr_trail_multiplier_lifecycle": "FIXED_AT_ENTRY_FOR_ENTIRE_TRADE",
        "atr_trail_entry_minimum_adx": str(HISTORICAL_MINIMUM_ADX_15M),
        "atr_trail_multiplier": str(HISTORICAL_ATR_TRAIL_MULTIPLIER),
        "atr_trail_policy": "ALL_ELIGIBLE_ENTRIES_ADX_GE_25_USE_2_50_ATR",
        "spread_assumption_pct": None,
        "spread_is_observed": False,
        "spread_handling": "UNKNOWN_NOT_MODELED_NEUTRAL_STRATEGY_SCORE",
        "slippage_per_share_rupees": str(get_historical_slippage_per_share()),
        "slippage_per_share_default_rupees": str(HISTORICAL_SLIPPAGE_PER_SHARE_DEFAULT),
        "slippage_per_share_environment_variable": HISTORICAL_SLIPPAGE_PER_SHARE_ENV,
        "required_prior_daily_sessions": REQUIRED_PRIOR_DAILY_SESSIONS,
        "adr_lookback_sessions": ADR_LOOKBACK_SESSIONS,
        "turnover_lookback_sessions": TURNOVER_LOOKBACK_SESSIONS,
        "time_of_day_rvol_sessions": TIME_OF_DAY_RVOL_SESSIONS,
        "indicator_warmup_5m_bars": INDICATOR_WARMUP_5M_BARS,
        "strategy_ema_period": STRATEGY_EMA_PERIOD,
        "strategy_atr_period": STRATEGY_ATR_PERIOD,
        "strategy_adx_period": STRATEGY_ADX_PERIOD,
        "strategy_rvol_period": STRATEGY_RVOL_PERIOD,
        "setup_policy": {
            "minimum_5m_history_bars": INDICATOR_WARMUP_5M_BARS,
            "minimum_15m_history_bars": MINIMUM_15M_CONTEXT_BARS,
            "minimum_same_session_5m_bars": SESSION_WARMUP_5M_BARS,
            "impulse_bar_counts": list(HISTORICAL_IMPULSE_BAR_COUNTS),
            "pullback_bar_counts": list(HISTORICAL_PULLBACK_BAR_COUNTS),
            "minimum_adx_15m": str(HISTORICAL_MINIMUM_ADX_15M),
            "minimum_adx_confirmation_bars": HISTORICAL_ADX_CONFIRMATION_BARS,
            "reject_consecutive_adx_declines": HISTORICAL_ADX_REJECT_CONSECUTIVE_DECLINES,
            "vwap_chop_filter": {
                "lookback_completed_5m_bars": HISTORICAL_VWAP_CHOP_LOOKBACK_BARS,
                "minimum_opening_window_5m_bars": HISTORICAL_VWAP_CHOP_MINIMUM_WINDOW_BARS,
                "opening_window_policy": "USE_AVAILABLE_CURRENT_SESSION_BARS_WITH_PROPORTIONAL_CROSSING_THRESHOLD",
                "require_contiguous_window": HISTORICAL_VWAP_CHOP_REQUIRE_COMPLETE_WINDOW,
                "reject_if_window_unavailable": HISTORICAL_VWAP_CHOP_REQUIRE_COMPLETE_WINDOW,
                "maximum_crossings_allowed": HISTORICAL_VWAP_CHOP_MAX_CROSSINGS,
                "reject_at_crossings": HISTORICAL_VWAP_CHOP_MAX_CROSSINGS + 1,
            },
            "long_pullback_rejection": {
                "final_candle_must_be_bullish": True,
                "minimum_close_location": str(HISTORICAL_LONG_PULLBACK_REJECTION_CLOSE_LOCATION_MINIMUM),
                "minimum_lower_wick_to_body_ratio": str(HISTORICAL_LONG_PULLBACK_REJECTION_LOWER_WICK_BODY_MINIMUM),
            },
            "pullback_retracement_long_minimum": str(HISTORICAL_LONG_MINIMUM_PULLBACK_RETRACEMENT),
            "pullback_retracement_short_minimum": str(HISTORICAL_SHORT_MINIMUM_PULLBACK_RETRACEMENT),
            "pullback_retracement_maximum": str(HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT),
            "structural_stop_atr_buffer_multiple": str(HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE),
            "trigger_minimum_body_fraction": str(HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION),
            "trigger_long_close_location_minimum": str(HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM),
            "trigger_short_close_location_maximum": str(HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM),
            "trigger_maximum_vwap_distance_atr": str(HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR),
            "long_trigger_maximum_range_atr": str(HISTORICAL_LONG_TRIGGER_MAXIMUM_RANGE_ATR),
            "short_trigger_maximum_range_atr": str(HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR),
            "long_impulse_quality": {
                "minimum_bullish_candles": HISTORICAL_LONG_IMPULSE_MIN_BULLISH_CANDLES,
                "maximum_counter_body_ratio": str(HISTORICAL_LONG_IMPULSE_MAX_COUNTER_BODY_RATIO),
                "minimum_final_close_location": str(HISTORICAL_LONG_IMPULSE_CLOSE_LOCATION_MINIMUM),
                "minimum_higher_high_higher_low_transition_fraction": str(HISTORICAL_LONG_STRUCTURE_MINIMUM_HIGHER_TRANSITION_FRACTION),
            },
            "short_impulse_quality": {
                "minimum_bearish_candles": HISTORICAL_SHORT_IMPULSE_MIN_BEARISH_CANDLES,
                "maximum_counter_body_ratio": str(HISTORICAL_SHORT_IMPULSE_MAX_COUNTER_BODY_RATIO),
                "maximum_final_close_location": str(HISTORICAL_SHORT_IMPULSE_CLOSE_LOCATION_MAXIMUM),
                "minimum_lower_high_lower_low_transition_fraction": str(HISTORICAL_SHORT_STRUCTURE_MINIMUM_LOWER_TRANSITION_FRACTION),
            },
            "short_pullback_rejection": {
                "final_candle_must_be_bearish": True,
                "maximum_close_location": str(HISTORICAL_SHORT_PULLBACK_REJECTION_CLOSE_LOCATION_MAXIMUM),
                "minimum_upper_wick_to_body_ratio": str(HISTORICAL_SHORT_PULLBACK_REJECTION_UPPER_WICK_BODY_MINIMUM),
            },
            "relative_strength_long_lookback_sessions": RELATIVE_STRENGTH_LONG_LOOKBACK,
            "relative_strength_short_lookback_sessions": RELATIVE_STRENGTH_SHORT_LOOKBACK,
            "relative_strength_score_base": str(HISTORICAL_RELATIVE_STRENGTH_SCORE_BASE),
            "relative_strength_score_points_per_percentage_point": str(HISTORICAL_RELATIVE_STRENGTH_SCORE_POINTS_PER_PERCENT),
            "score_weights": {name: weight for name, weight in HISTORICAL_SCORE_WEIGHTS},
            "score_component_minimum": str(HISTORICAL_SCORE_COMPONENT_MINIMUM),
            "score_component_maximum": str(HISTORICAL_SCORE_COMPONENT_MAXIMUM),
            "score_validation_tolerance": str(HISTORICAL_SCORE_VALIDATION_TOLERANCE),
            "adx_score_base": str(HISTORICAL_ADX_SCORE_BASE),
            "adx_score_anchor": str(HISTORICAL_ADX_SCORE_ANCHOR),
            "adx_score_points_per_unit": str(HISTORICAL_ADX_SCORE_POINTS_PER_UNIT),
            "rvol_score_normalizer": str(HISTORICAL_RVOL_SCORE_NORMALIZER),
            "pullback_score_center": str(HISTORICAL_PULLBACK_SCORE_CENTER),
            "pullback_score_scale": str(HISTORICAL_PULLBACK_SCORE_SCALE),
            "candle_body_score_full_scale_fraction": str(HISTORICAL_CANDLE_BODY_SCORE_FULL_SCALE_FRACTION),
            "candle_long_close_score_anchor": str(HISTORICAL_CANDLE_LONG_CLOSE_SCORE_ANCHOR),
            "candle_short_close_score_anchor": str(HISTORICAL_CANDLE_SHORT_CLOSE_SCORE_ANCHOR),
            "candle_close_score_range": str(HISTORICAL_CANDLE_CLOSE_SCORE_RANGE),
            "candle_body_score_weight": str(HISTORICAL_CANDLE_BODY_SCORE_WEIGHT),
            "candle_close_score_weight": str(HISTORICAL_CANDLE_CLOSE_SCORE_WEIGHT),
            "candle_spread_score_weight": str(HISTORICAL_CANDLE_SPREAD_SCORE_WEIGHT),
            "unknown_spread_neutral_score": str(HISTORICAL_UNKNOWN_SPREAD_NEUTRAL_SCORE),
            "spread_score_base": str(HISTORICAL_SPREAD_SCORE_BASE),
        },
        "indicator_parity_absolute_tolerance": str(INDICATOR_PARITY_ABSOLUTE_TOLERANCE),
        "indicator_parity_relative_tolerance": str(INDICATOR_PARITY_RELATIVE_TOLERANCE),
        "session_warmup_5m_bars": SESSION_WARMUP_5M_BARS,
        "minimum_15m_context_bars": MINIMUM_15M_CONTEXT_BARS,
        "minimum_breadth_observations": MINIMUM_BREADTH_OBSERVATIONS,
        "default_historical_replay_period": DEFAULT_HISTORICAL_REPLAY_PERIOD,
        "historical_replay_period_months": dict(HISTORICAL_REPLAY_PERIOD_MONTHS),
        "daily_history_warmup_calendar_days": DAILY_HISTORY_WARMUP_CALENDAR_DAYS,
        "intraday_history_warmup_calendar_days": INTRADAY_HISTORY_WARMUP_CALENDAR_DAYS,
        "fyers_intraday_request_max_calendar_days": FYERS_INTRADAY_REQUEST_MAX_CALENDAR_DAYS,
        "fyers_daily_request_max_calendar_days": FYERS_DAILY_REQUEST_MAX_CALENDAR_DAYS,
        "legacy_default_history_request_calendar_days": HISTORY_REQUEST_CALENDAR_DAYS,
        "legacy_evaluation_session_count_not_used_as_replay_filter": EVALUATION_SESSION_COUNT,
        "legacy_daily_history_provider_days": DAILY_HISTORY_PROVIDER_DAYS,
        "legacy_intraday_history_provider_days": INTRADAY_HISTORY_PROVIDER_DAYS,
        "evaluation_session_policy": "ALL_NSE_SESSIONS_IN_SELECTED_REPLAY_PERIOD",
        "five_minute_bars_per_15m": FIVE_MINUTE_BARS_PER_15M,
        "five_minute_interval_seconds": FIVE_MINUTE_INTERVAL_SECONDS,
        "five_minute_interval_minutes": FIVE_MINUTE_INTERVAL_MINUTES,
        "fifteen_minute_interval_seconds": FIFTEEN_MINUTE_INTERVAL_SECONDS,
        "fifteen_minute_completion_offset_seconds": FIFTEEN_MINUTE_COMPLETION_OFFSET_SECONDS,
        "regime_confirmation_bars": REGIME_CONFIRMATION_BARS,
        "relative_strength_long_lookback": RELATIVE_STRENGTH_LONG_LOOKBACK,
        "relative_strength_short_lookback": RELATIVE_STRENGTH_SHORT_LOOKBACK,
        "historical_relative_strength_score_base": str(HISTORICAL_RELATIVE_STRENGTH_SCORE_BASE),
        "historical_relative_strength_score_points_per_percent": str(HISTORICAL_RELATIVE_STRENGTH_SCORE_POINTS_PER_PERCENT),
        "progress_bar_report_interval": PROGRESS_BAR_REPORT_INTERVAL,
        "coverage_gap_sample_limit": COVERAGE_GAP_SAMPLE_LIMIT,
        "minimum_outcome_sample_trades": MINIMUM_OUTCOME_SAMPLE_TRADES,
        "outcome_bootstrap_samples": OUTCOME_BOOTSTRAP_SAMPLES,
        "outcome_bootstrap_seed": OUTCOME_BOOTSTRAP_SEED,
        "outcome_confidence_interval_lower_fraction": str(OUTCOME_CONFIDENCE_INTERVAL_LOWER_FRACTION),
        "outcome_confidence_interval_upper_fraction": str(OUTCOME_CONFIDENCE_INTERVAL_UPPER_FRACTION),
        "outcome_var_tail_fraction": str(OUTCOME_VAR_TAIL_FRACTION),
        "outcome_legacy_compatibility_horizon_trades": OUTCOME_LEGACY_COMPATIBILITY_HORIZON_TRADES,
        "outcome_time_bucket_minutes": OUTCOME_TIME_BUCKET_MINUTES,
        "risk_adjusted_annual_trading_sessions": RISK_ADJUSTED_ANNUAL_TRADING_SESSIONS,
        "minimum_risk_adjusted_daily_observations": MINIMUM_RISK_ADJUSTED_DAILY_OBSERVATIONS,
        "price_only_diagnostic_fixed_cost_per_trade_rupees": str(PRICE_ONLY_DIAGNOSTIC_FIXED_COST_PER_TRADE),
        "nse_regular_session_open_minutes": NSE_REGULAR_SESSION_OPEN_MINUTES,
        "nse_regular_session_close_minutes": NSE_REGULAR_SESSION_CLOSE_MINUTES,
        "outcome_ruin_simulation_trades": OUTCOME_RUIN_SIMULATION_TRADES,
        "outcome_ruin_risk_fraction": str(OUTCOME_RUIN_RISK_FRACTION),
        "outcome_ruin_capital_floor": str(OUTCOME_RUIN_CAPITAL_FLOOR),
        "outcome_ruin_per_trade_floor": str(OUTCOME_RUIN_PER_TRADE_FLOOR),
        "minimum_sensitivity_comparison_trades": MINIMUM_SENSITIVITY_COMPARISON_TRADES,
        "minimum_walk_forward_trades": MINIMUM_WALK_FORWARD_TRADES,
        "walk_forward_minimum_trades_per_fold": WALK_FORWARD_MINIMUM_TRADES_PER_FOLD,
        "walk_forward_min_folds": WALK_FORWARD_MIN_FOLDS,
        "walk_forward_max_folds": WALK_FORWARD_MAX_FOLDS,
        "walk_forward_minimum_holdout_trades": WALK_FORWARD_MINIMUM_HOLDOUT_TRADES,
        "walk_forward_fold_bootstrap_samples": WALK_FORWARD_FOLD_BOOTSTRAP_SAMPLES,
        "walk_forward_holdout_bootstrap_samples": WALK_FORWARD_HOLDOUT_BOOTSTRAP_SAMPLES,
        "walk_forward_folds": WALK_FORWARD_FOLDS,
        "walk_forward_holdout_fraction": str(WALK_FORWARD_HOLDOUT_FRACTION),
        "walk_forward_embargo_trades": WALK_FORWARD_EMBARGO_TRADES,
        "minimum_holdout_fraction": str(MINIMUM_HOLDOUT_FRACTION),
        "maximum_holdout_fraction": str(MAXIMUM_HOLDOUT_FRACTION),
        "r_multiple_division_epsilon": str(R_MULTIPLE_DIVISION_EPSILON),
        "max_historical_risk_fraction": str(MAX_HISTORICAL_RISK_FRACTION),
        "max_historical_daily_loss_fraction": str(MAX_HISTORICAL_DAILY_LOSS_FRACTION),
        "minimum_discovery_development_trades": MINIMUM_DISCOVERY_DEVELOPMENT_TRADES,
        "minimum_discovery_validation_trades": MINIMUM_DISCOVERY_VALIDATION_TRADES,
        "minimum_discovery_holdout_trades": MINIMUM_DISCOVERY_HOLDOUT_TRADES,
        "missed_trade_audit": {
            "daily_context_sessions": MISSED_AUDIT_DAILY_CONTEXT_SESSIONS,
            "intraday_history_days": MISSED_AUDIT_INTRADAY_HISTORY_DAYS,
            "special_session_entry_buffer_minutes": MISSED_AUDIT_SPECIAL_SESSION_ENTRY_BUFFER_MINUTES,
            "nearby_scan_tolerance_seconds": MISSED_AUDIT_NEARBY_SCAN_TOLERANCE_SECONDS,
            "neutral_context_score": MISSED_AUDIT_NEUTRAL_CONTEXT_SCORE,
            "shutdown_poll_attempts": MISSED_AUDIT_SHUTDOWN_POLL_ATTEMPTS,
            "shutdown_poll_interval_seconds": MISSED_AUDIT_SHUTDOWN_POLL_INTERVAL_SECONDS,
            "adr_lookback_sessions": ADR_LOOKBACK_SESSIONS,
            "time_of_day_rvol_sessions": TIME_OF_DAY_RVOL_SESSIONS,
            "indicator_warmup_5m_bars": INDICATOR_WARMUP_5M_BARS,
            "minimum_15m_context_bars": MINIMUM_15M_CONTEXT_BARS,
            "session_warmup_5m_bars": SESSION_WARMUP_5M_BARS,
        },
        "independent_discovery": {
            "ema_periods": [DISCOVERY_EMA_FAST_PERIOD, DISCOVERY_EMA_SLOW_PERIOD, DISCOVERY_EMA_TREND_PERIOD],
            "rsi_period": DISCOVERY_RSI_PERIOD,
            "adx_period": DISCOVERY_ADX_PERIOD,
            "atr_period": DISCOVERY_ATR_PERIOD,
            "rvol_period": DISCOVERY_RVOL_PERIOD,
            "opening_range_bars": DISCOVERY_OPENING_RANGE_BARS,
            "minimum_history_bars": DISCOVERY_MINIMUM_HISTORY_BARS,
            "minimum_series_bars": DISCOVERY_MINIMUM_SERIES_BARS,
            "minimum_sessions": DISCOVERY_MINIMUM_SESSIONS,
            "adx_floors": list(DISCOVERY_ADX_FLOORS),
            "donchian_configs": [[lookback, str(rvol)] for lookback, rvol in DISCOVERY_DONCHIAN_CONFIGS],
            "rvol_floors": [str(value) for value in DISCOVERY_RVOL_FLOORS],
            "rsi_levels": list(DISCOVERY_RSI_LEVELS),
            "default_adx_floor": DISCOVERY_DEFAULT_ADX_FLOOR,
            "rsi_trend_long_min": str(DISCOVERY_RSI_TREND_LONG_MIN),
            "rsi_trend_short_max": str(DISCOVERY_RSI_TREND_SHORT_MAX),
            "rsi_vwap_long_min": str(DISCOVERY_RSI_VWAP_LONG_MIN),
            "rsi_vwap_short_max": str(DISCOVERY_RSI_VWAP_SHORT_MAX),
            "rsi_scale_max": str(DISCOVERY_RSI_SCALE_MAX),
            "special_session_buffer_minutes": DISCOVERY_SPECIAL_SESSION_BUFFER_MINUTES,
            "score_quantization": str(DISCOVERY_SCORE_QUANTIZATION),
            "score_base": str(DISCOVERY_SCORE_BASE),
            "score_max": str(DISCOVERY_SCORE_MAX),
            "scoring": {
                "ema_adx_cap": str(DISCOVERY_EMA_ADX_CAP),
                "ema_adx_scale": str(DISCOVERY_EMA_ADX_SCALE),
                "ema_alignment_cap": str(DISCOVERY_EMA_ALIGNMENT_CAP),
                "ema_alignment_scale": str(DISCOVERY_EMA_ALIGNMENT_SCALE),
                "ema_rsi_cap": str(DISCOVERY_EMA_RSI_CAP),
                "ema_rsi_scale": str(DISCOVERY_EMA_RSI_SCALE),
                "donchian_extension_cap": str(DISCOVERY_DONCHIAN_EXTENSION_CAP),
                "donchian_extension_scale": str(DISCOVERY_DONCHIAN_EXTENSION_SCALE),
                "donchian_rvol_cap": str(DISCOVERY_DONCHIAN_RVOL_CAP),
                "donchian_rvol_scale": str(DISCOVERY_DONCHIAN_RVOL_SCALE),
                "donchian_adx_cap": str(DISCOVERY_DONCHIAN_ADX_CAP),
                "donchian_adx_scale": str(DISCOVERY_DONCHIAN_ADX_SCALE),
                "vwap_reclaim_cap": str(DISCOVERY_VWAP_RECLAIM_CAP),
                "vwap_reclaim_scale": str(DISCOVERY_VWAP_RECLAIM_SCALE),
                "vwap_rvol_cap": str(DISCOVERY_VWAP_RVOL_CAP),
                "vwap_rvol_scale": str(DISCOVERY_VWAP_RVOL_SCALE),
                "vwap_alignment_cap": str(DISCOVERY_VWAP_ALIGNMENT_CAP),
                "vwap_alignment_scale": str(DISCOVERY_VWAP_ALIGNMENT_SCALE),
                "rsi_reversal_cap": str(DISCOVERY_RSI_REVERSAL_CAP),
                "rsi_reversal_scale": str(DISCOVERY_RSI_REVERSAL_SCALE),
                "rsi_penetration_cap": str(DISCOVERY_RSI_PENETRATION_CAP),
                "rsi_penetration_scale": str(DISCOVERY_RSI_PENETRATION_SCALE),
                "opening_extension_cap": str(DISCOVERY_OPENING_EXTENSION_CAP),
                "opening_extension_scale": str(DISCOVERY_OPENING_EXTENSION_SCALE),
                "opening_rvol_cap": str(DISCOVERY_OPENING_RVOL_CAP),
                "opening_rvol_scale": str(DISCOVERY_OPENING_RVOL_SCALE),
            },
            "exit_modes": ["TRAILING_STOP_EOD"],
            "stop_atr_multiple": str(DISCOVERY_STOP_ATR_MULTIPLE),
            "minimum_stop_pct": str(DISCOVERY_MINIMUM_STOP_PCT),
            "maximum_stop_pct": str(DISCOVERY_MAXIMUM_STOP_PCT),
            "development_fraction": str(DISCOVERY_DEVELOPMENT_FRACTION),
            "validation_end_fraction": str(DISCOVERY_VALIDATION_END_FRACTION),
        },
        "simulator_risk_policy_source": "services.historical_replay_policy; PAPER_MAX_OPEN_POSITIONS is read from services.paper_risk_config",
        "configured_max_open_positions": HISTORICAL_MAX_OPEN_POSITIONS,
        "position_count_scaling_basis": {
            "baseline_positions": HISTORICAL_BASELINE_POSITION_COUNT,
            "configured_positions": HISTORICAL_MAX_OPEN_POSITIONS,
            "scale": str(HISTORICAL_POSITION_COUNT_SCALE),
        },
        "risk_sizing_basis": "CURRENT_MARKED_PORTFOLIO_EQUITY_AT_EACH_ENTRY",
        "entry_windows_ist": [[start.strftime("%H:%M"), end.strftime("%H:%M")] for start, end in ENTRY_WINDOWS],
        "eod_cutoff_ist": EOD_CUTOFF.strftime("%H:%M"),
        "residual_stop_risk_fallback_r": str(RESIDUAL_STOP_RISK_FALLBACK_R),
        "trailing_stop_minimum_improvement_r": str(TRAILING_STOP_MINIMUM_IMPROVEMENT_R),
        "trailing_stop_minimum_improvement_abs": str(TRAILING_STOP_MINIMUM_IMPROVEMENT_ABS),
        "max_consecutive_losses": MAX_CONSECUTIVE_LOSSES,
        "consecutive_loss_scope": "NSE_SESSION",
        "risk_configuration": historical_simulation_kwargs(),
        "weekly_loss_warning_pct": str(HISTORICAL_WEEKLY_LOSS_WARNING_PCT),
        "weekly_loss_limit_pct": str(HISTORICAL_WEEKLY_LOSS_LIMIT_PCT),
        "max_peak_drawdown_pct": str(HISTORICAL_MAX_PEAK_DRAWDOWN_PCT),
        "peak_drawdown_halt_recovery": "ENTRY_HALT_FOR_BREACH_WEEK_ONLY; REENABLE_AT_NEXT_ISO_WEEK_FIRST_SESSION; PRESERVE_PEAK_EQUITY",
        "max_daily_losses": HISTORICAL_MAX_DAILY_LOSSES,
        "risk_per_trade_pct": str(HISTORICAL_RISK_PER_TRADE_PCT),
        "daily_loss_limit_pct": str(HISTORICAL_DAILY_LOSS_LIMIT_PCT),
        "minimum_stop_distance_pct": str(HISTORICAL_MINIMUM_STOP_DISTANCE_PCT),
        "minimum_stop_distance_atr_multiple": str(HISTORICAL_MINIMUM_STOP_DISTANCE_ATR_MULTIPLE),
        "maximum_stop_distance_pct": str(HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT),
        "global_active_stop_risk_pct": str(HISTORICAL_GLOBAL_ACTIVE_STOP_RISK_PCT),
    }
