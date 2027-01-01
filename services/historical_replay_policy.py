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
HISTORICAL_MINIMUM_STOP_DISTANCE_PCT = Decimal("0.60")
HISTORICAL_MAXIMUM_STOP_DISTANCE_PCT = Decimal("1.50")
HISTORICAL_MIS_MAX_LEVERAGE = Decimal("4.00")
HISTORICAL_CASH_UTILIZATION_CAP = Decimal("0.98")
HISTORICAL_MAX_PARTICIPATION_PCT = Decimal("3.50")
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

HISTORICAL_POLICY_VERSION = "gold-master-v2.0-historical-only"

# Strategy decision thresholds are directional and regime-specific.
# BASELINE_SCORE_THRESHOLD remains the generic/default score floor and
# score-only diagnostic reference; regime-specific baseline selection uses this map.
BASELINE_SCORE_THRESHOLD = 75
WEAK_REGIME_SCORE_THRESHOLD = 82
HISTORICAL_STRONG_BULLISH_SCORE_THRESHOLD = 75
HISTORICAL_STRONG_BEARISH_SCORE_THRESHOLD = 75
HISTORICAL_WEAK_BEARISH_SCORE_THRESHOLD = 95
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
HISTORICAL_WEAK_BULLISH_ALLOWED_DAILY_REGIMES = ("BULLISH_DAILY_PROXY", "SIDEWAYS_DAILY_PROXY")
HISTORICAL_WEAK_BULLISH_DAILY_REGIME_GATE_POLICY = "WEAK_BULLISH_ONLY_ALLOW_BULLISH_OR_SIDEWAYS_REJECT_BEARISH_FAIL_CLOSED_UNAVAILABLE"

# Replay data sufficiency and warm-up requirements.
REQUIRED_PRIOR_DAILY_SESSIONS = 21
GOLD_MASTER_V2_REQUIRED_PRIOR_DAILY_SESSIONS = 34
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
HISTORICAL_MINIMUM_TIME_OF_DAY_RVOL = Decimal("0.80")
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
HISTORICAL_MINIMUM_PULLBACK_RETRACEMENT = Decimal("0.25")
HISTORICAL_MAXIMUM_PULLBACK_RETRACEMENT = Decimal("0.60")
HISTORICAL_STRUCTURAL_STOP_ATR_BUFFER_MULTIPLE = Decimal("0.85")
HISTORICAL_TRIGGER_MINIMUM_BODY_FRACTION = Decimal("0.50")
HISTORICAL_TRIGGER_MINIMUM_RANGE_ATR = Decimal("0.75")
HISTORICAL_TRIGGER_LONG_CLOSE_LOCATION_MINIMUM = Decimal("0.70")
HISTORICAL_TRIGGER_SHORT_CLOSE_LOCATION_MAXIMUM = Decimal("0.30")
HISTORICAL_TRIGGER_MAXIMUM_VWAP_DISTANCE_ATR = Decimal("2.20")
HISTORICAL_SHORT_TRIGGER_MAXIMUM_RANGE_ATR = Decimal("1.35")
HISTORICAL_SHORT_MINIMUM_BREAKOUT_DISPLACEMENT_ATR = Decimal("0.10")
HISTORICAL_SHORT_MINIMUM_DIRECTIONAL_RELATIVE_STRENGTH_SCORE = Decimal("60")
# SHORT-only trend-quality confirmation, used by historical replay only.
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
# Operator-selectable replay windows. Intraday requests stay below FYERS' 100-day
# minute-resolution request cap; daily requests stay below its 366-day cap.
DEFAULT_HISTORICAL_REPLAY_PERIOD = "1M"
HISTORICAL_REPLAY_PERIOD_MONTHS = {"1M": 1, "3M": 3, "6M": 6, "1Y": 12}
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
HISTORICAL_ATR_TRAIL_MULTIPLIER = Decimal("1.50")

# Historical-side ratchet granularity prevents tiny stop churn.
TRAILING_STOP_MINIMUM_IMPROVEMENT_R = Decimal("0.25")
TRAILING_STOP_MINIMUM_IMPROVEMENT_ABS = Decimal("0.15")

# Historical replay pauses entries after three consecutive losses within one NSE session.
# This historical-only scope intentionally does not change the live paper broker.
MAX_CONSECUTIVE_LOSSES = 3
ENTRY_WINDOWS = (
    (datetime.strptime("09:30", "%H:%M").time(), datetime.strptime("15:00", "%H:%M").time()),
)
# Deliberate morning-only counterfactual; it differs from the 14:45 baseline.
ENTRY_WINDOW_COUNTERFACTUAL = (
    (datetime.strptime("09:45", "%H:%M").time(), datetime.strptime("11:30", "%H:%M").time()),
)
EOD_CUTOFF = datetime.strptime("15:15", "%H:%M").time()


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
        "gold_master_v2": True,
    }


def historical_policy_snapshot():
    """Return the effective Gold Master v2.0 historical-only policy."""
    position_count = HISTORICAL_MAX_OPEN_POSITIONS
    position_limits = historical_position_scaled_risk_limits(position_count)
    return {
        "version": "GOLD_MASTER_V2.0",
        "strategy_authority": "GOLD_MASTER_V2.0",
        "strategy_scope": "HISTORICAL_REPLAY_ONLY",
        "legacy_score_thresholds_applied": False,
        "entry_windows_ist": [["09:30", "15:00"]],
        "eod_square_off_time_ist": "15:15",
        "timeframes": {"execution": "5M", "macro_trend": "15M", "orb": "09:15-09:30"},
        "market_regime": {
            "benchmark": "NIFTY 50",
            "long": "CLOSE>VWAP AND EMA20_15M>EMA50_15M",
            "short": "CLOSE<VWAP AND EMA20_15M<EMA50_15M",
            "adx14_5m_minimum": "20",
            "atr14_5m_minimum": "max(12.0,0.85*SMA(ATR14,50))",
            "er10_5m_minimum": "0.35",
            "vwap_crosses_since_0945_maximum": 3,
        },
        "stock_regime": {
            "natr_pct_minimum": "max(0.12%,0.85*20D_MEDIAN_NATR)",
            "rvol20_minimum": "1.25",
            "adx14_5m_minimum": "22",
            "er10_5m_minimum": "0.35",
            "orb": "LONG_CLOSE_ABOVE_0915_0930_HIGH;SHORT_CLOSE_BELOW_0915_0930_LOW",
            "vwap": "LONG_CLOSE_AND_PULLBACK_LOW_ABOVE_VWAP;SHORT_CLOSE_AND_PULLBACK_HIGH_BELOW_VWAP",
        },
        "alignment_and_priority": {
            "long_relative_strength_minimum": "STOCK_PCT_CHANGE>=NIFTY_PCT_CHANGE+0.15%",
            "short_relative_strength_maximum": "STOCK_PCT_CHANGE<=NIFTY_PCT_CHANGE-0.15%",
            "sector_alignment": "LONG_SECTOR_INDEX>SECTOR_VWAP;SHORT_SECTOR_INDEX<SECTOR_VWAP",
            "sector_index_symbol_source": "FYERS_NSE_CM_SYMBOL_MASTER_2026-12-31",
            "priority": "ABS(INTRADAY_ALPHA)*RVOL",
            "intraday_alpha_operational_definition": "STOCK_SESSION_PCT_CHANGE_MINUS_NIFTY_SESSION_PCT_CHANGE",
        },
        "impulse_pullback_trigger": {
            "impulse_span_atr_minimum": "2.0",
            "expanding_trend_candles_minimum": 2,
            "expanding_trend_candle_definition": "DIRECTIONAL_CANDLE_RANGE_GREATER_THAN_PREVIOUS_CANDLE_RANGE",
            "impulse_peak_maximum_age_bars": 15,
            "long_retracement": ["0.382", "0.50"],
            "short_retracement": ["0.236", "0.50"],
            "long_invalidation_close_beyond": "0.618",
            "short_invalidation_close_beyond": "0.618",
            "zone_entry_maximum_bars": 6,
            "maximum_bars_inside_zone": 3,
            "maximum_bars_to_trigger_from_peak": 8,
            "trigger_range_atr_minimum": "0.75",
            "trigger_body_fraction_minimum": "0.50",
            "long_close_location_minimum": "0.70",
            "short_close_location_maximum": "0.30",
            "entry_execution": "NEXT_5M_BAR_OPEN",
        },
        "circuit_guard": {
            "initial_dynamic_band_pct": "10.0",
            "minimum_distance_pct_from_both_boundaries": "1.5",
            "check_points": ["SIGNAL_CANDLE_CLOSE", "NEXT_BAR_ENTRY_OPEN"],
            "method": "CONSERVATIVE_FAIL_CLOSED_NO_HISTORICAL_FLEX_RECONSTRUCTION",
        },
        "initial_stop": {
            "long": "FLOOR((PULLBACK_SWING_LOW-0.40*ATR14)/0.05)*0.05",
            "short": "CEIL((PULLBACK_SWING_HIGH+0.40*ATR14)/0.05)*0.05",
            "minimum_distance": "1.0*ATR14",
            "maximum_distance": "1.8*ATR14",
        },
        "sizing": {
            "dynamic_risk_pct": str(HISTORICAL_RISK_PER_TRADE_PCT),
            "max_open_positions_from_config": position_count,
            "final_quantity": "MIN(FLOOR(DYNAMIC_RISK_INR/R_POINTS),FLOOR(SLOT_CAPITAL_INR*4.0/ENTRY_PRICE))",
            "mis_leverage": "4.0x",
            "margin_fraction": "25%",
            "minimum_shares": 10,
            "minimum_gross_notional_inr": "25000",
            "minimum_actual_risk_inr": "MAX(250,0.35*DYNAMIC_RISK_INR)",
            "maximum_round_trip_cost_pct_of_actual_risk": "12%",
            "round_trip_cost": "MIN(40,0.0006*TURNOVER)+(0.00033*TURNOVER)+(0.10*QTY)",
            "cash_buffer": "AVAILABLE_CASH>=(TURNOVER/4.0)*1.05",
            "global_active_stop_risk_pct": str(position_limits["global_active_stop_risk_pct"]),
        },
        "portfolio_governance": {
            "max_new_entries_per_5m_bar": 2,
            "max_one_entry_per_sector_per_15m": True,
            "daily_kill_switch_realized_r": "-3.0",
            "daily_kill_switch_consecutive_true_losses": 3,
            "true_loss_definition": "REALIZED_R_LT_0",
            "scratch_neutral_range": "0_TO_PLUS_0.10R",
        },
        "early_exits": {
            "structural_close": "LONG_CLOSE<PULLBACK_SWING_LOW;SHORT_CLOSE>PULLBACK_SWING_HIGH",
            "stagnation": "BARS_IN_TRADE>=4 AND PEAK_R<0.40 AND CLOSE_R<-0.15",
            "activation": "BEFORE_1.20R",
            "evaluation": "COMPLETED_BAR_CLOSE_EXECUTE_NEXT_BAR_OPEN",
        },
        "trailing_stop": {
            "tiers": [
                {"peak_r_below": "0.85", "protect_r": "-1.00"},
                {"peak_r_from": "0.85", "peak_r_below": "1.20", "protect_r": "-0.35"},
                {"peak_r_from": "1.20", "peak_r_below": "1.55", "protect_r": "0.10"},
                {"peak_r_from": "1.55", "peak_r_below": "2.00", "protect_r": "1.00"},
                {"peak_r_from": "2.00", "peak_r_below": "2.50", "protect_r": "1.55"},
                {"peak_r_from": "2.50", "peak_r_below": "3.00", "protect_r": "2.05"},
                {"peak_r_from": "3.00", "protect_r": "PEAK_R_MINUS_0.45"},
            ],
            "minimum_ratchet_improvement": "MAX(0.25*R_POINTS,0.15)",
            "tick_rounding": "0.05",
            "stop_activation": "NEXT_5M_BAR",
            "monotonic": True,
        },
        "data_limitations": [
            "No timestamped historical NSE dynamic-band flex events or effective-dated per-security NSE price-band classifications are loaded. The 10% initial dynamic-band guard is conservative only for securities under the F&O dynamic-band regime; it is not exact reconstruction of a fixed-band security.",
            "No archived broker 09:00 margin sync results or temporary symbol-level 4x MIS blocks.",
            "No effective-dated NIFTY 50 constituent membership archive in the current replay pipeline.",
            "Sector-index instrument symbols are mapped using the FYERS 2026-12-31 NSE cash-market master. Newer indices may have no historical candles before their official launch date; those sessions fail closed.",
            "Sector-to-stock assignments are a 2026-12-31 mapping snapshot, not effective-dated historic sector classifications.",
        ],
    }
