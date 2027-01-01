"""Gold Master v2.0 historical signal wrapper and replay diagnostics.

Only completed historical candles are used to generate candidates. Portfolio
execution is handled separately by the isolated historical replay simulator.
"""
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from core.time_utils import normalize_epoch_seconds, epoch_ist_date
from services.strategy_engine import dec
from services.historical_replay_policy import (
    COVERAGE_GAP_SAMPLE_LIMIT,
    FIVE_MINUTE_INTERVAL_SECONDS,
    FIVE_MINUTE_INTERVAL_MINUTES,
)

IST = ZoneInfo("Asia/Kolkata")


def filter_nse_session_candles(candles_by_symbol, holidays, special_sessions=None):
    """Keep only verified 5m candles inside the date-specific NSE cash session."""
    from datetime import time as clock_time
    from services.exchange_calendar import nse_session_schedule

    filtered = {}
    diagnostics = {"input_candles": 0, "accepted_candles": 0,
                   "excluded_non_session_candles": 0, "excluded_invalid_candles": 0,
                   "excluded_by_symbol": {}, "invalid_by_symbol": {},
                   "misaligned_by_symbol": {}, "excluded_samples": []}
    for symbol, rows in candles_by_symbol.items():
        accepted = []
        excluded = 0
        excluded_non_session = 0
        excluded_invalid = 0
        for row in rows:
            diagnostics["input_candles"] += 1
            try:
                ts = normalize_epoch_seconds(row["timestamp"])
                local = datetime.fromtimestamp(ts, timezone.utc).astimezone(IST)
            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                excluded += 1
                excluded_invalid += 1
                diagnostics["invalid_by_symbol"][symbol] = (
                    diagnostics["invalid_by_symbol"].get(symbol, 0) + 1
                )
                if len(diagnostics["excluded_samples"]) < COVERAGE_GAP_SAMPLE_LIMIT:
                    diagnostics["excluded_samples"].append({
                        "symbol": symbol, "timestamp": None,
                        "local_time": None, "reason": "INVALID_CANDLE_TIMESTAMP",
                    })
                continue
            if ts % FIVE_MINUTE_INTERVAL_SECONDS:
                excluded += 1
                excluded_invalid += 1
                diagnostics["misaligned_by_symbol"][symbol] = (
                    diagnostics["misaligned_by_symbol"].get(symbol, 0) + 1
                )
                if len(diagnostics["excluded_samples"]) < COVERAGE_GAP_SAMPLE_LIMIT:
                    diagnostics["excluded_samples"].append({
                        "symbol": symbol, "timestamp": ts,
                        "local_time": local.isoformat(), "reason": "MISALIGNED_5M_TIMESTAMP",
                    })
                continue
            schedule = nse_session_schedule(local.date(), holidays, special_sessions)
            clock = local.time().replace(tzinfo=None)
            in_session = bool(
                schedule
                and schedule["open_time"] <= clock
                and clock < schedule["close_time"]
                and (clock.hour * 60 + clock.minute
                     - (schedule["open_time"].hour * 60 + schedule["open_time"].minute)) % FIVE_MINUTE_INTERVAL_MINUTES == 0
            )
            if not in_session:
                excluded += 1
                excluded_non_session += 1
                if len(diagnostics["excluded_samples"]) < COVERAGE_GAP_SAMPLE_LIMIT:
                    diagnostics["excluded_samples"].append({
                        "symbol": symbol, "timestamp": ts,
                        "local_time": local.isoformat(),
                        "reason": "NON_NSE_TRADING_DAY_OR_UNVERIFIED_SPECIAL_SESSION"
                                  if schedule is None else "OUTSIDE_NSE_CASH_SESSION",
                    })
                continue
            accepted.append(row)
        filtered[symbol] = accepted
        if excluded:
            diagnostics["excluded_by_symbol"][symbol] = excluded
        if excluded_invalid:
            diagnostics["excluded_invalid_candles"] += excluded_invalid
        diagnostics["accepted_candles"] += len(accepted)
        diagnostics["excluded_non_session_candles"] += excluded_non_session
    return filtered, diagnostics


def generate_point_in_time_signals(candles_by_symbol, daily_by_symbol, tick_sizes,
                                   index_daily, *, progress_callback=None,
                                   evaluation_session_dates=None,
                                   holidays=None, special_sessions=None, calendar_years=None,
                                   index_5m=None, sector_5m_by_symbol=None):
    """Generate Gold Master v2.0 signals from completed historical candles only."""
    from services.exchange_calendar import ensure_nse_calendar_years
    calendar_collections = [
        candles_by_symbol, daily_by_symbol,
        {"index_daily": index_daily},
        {"index_5m": index_5m or [],
         "sector_5m": sector_5m_by_symbol or {}},
    ]
    observed_calendar_years = set()
    for collection in calendar_collections:
        for rows in (collection or {}).values():
            for row in rows or []:
                try:
                    observed_calendar_years.add(epoch_ist_date(row["timestamp"]).year)
                except (KeyError, TypeError, ValueError, ArithmeticError, OverflowError):
                    continue

    if holidays is None and special_sessions is None and calendar_years is None:
        calendar = ensure_nse_calendar_years(observed_calendar_years)
        if not calendar.get("available"):
            raise RuntimeError(
                str(calendar.get("reason") or "VERIFIED_NSE_HOLIDAY_CALENDAR_UNAVAILABLE")
            )
        holidays = calendar.get("holidays") or set()
        special_sessions = calendar.get("special_sessions") or {}
        calendar_years = calendar.get("calendar_years") or []
    elif holidays is None or special_sessions is None or calendar_years is None:
        raise ValueError(
            "EXPLICIT_HISTORICAL_CALENDAR_REQUIRES_HOLIDAYS_SPECIAL_SESSIONS_AND_VERIFIED_YEARS"
        )
    verified_calendar_years = {
        int(year) for year in (calendar_years or [])
        if not isinstance(year, bool)
    }
    if not verified_calendar_years:
        raise ValueError("HISTORICAL_CALENDAR_HAS_NO_VERIFIED_YEAR_COVERAGE")
    missing_calendar_years = sorted(observed_calendar_years - verified_calendar_years)
    if missing_calendar_years:
        raise ValueError(
            "HISTORICAL_CALENDAR_DOES_NOT_COVER_INPUT_DATA_YEARS: "
            f"missing={missing_calendar_years}; "
            f"verified={sorted(verified_calendar_years)}"
        )

    # Gold Master v2.0 replaces the former score-based historical setup policy.
    # The existing <=3-worker/central-portfolio architecture is preserved inside
    # the isolated v2.0 replay module; live scanner and shared strategy modules are
    # not involved in candidate generation.
    from services.historical_gold_master_v2 import generate_gold_master_v2_signals
    return generate_gold_master_v2_signals(
        candles_by_symbol, daily_by_symbol, tick_sizes, index_daily, index_5m or [],
        sector_5m_by_symbol or {},
        evaluation_session_dates=evaluation_session_dates,
        holidays=holidays, special_sessions=special_sessions,
        progress_callback=progress_callback,
    )


def regime_breakdown(trades):
    grouped = defaultdict(list)
    for trade in trades:
        # Attribute performance to the intraday regime recorded at entry.
        # Keep the daily proxy as a separate diagnostic field on each trade.
        regime = trade.get("market_regime") or trade.get("regime_proxy") or "UNCLASSIFIED"
        grouped[str(regime)].append(trade)
    result = {}
    for regime, rows in sorted(grouped.items()):
        values = [dec(x["net_pnl"]) for x in rows]
        wins = [x for x in values if x > 0]
        losses = [-x for x in values if x < 0]
        result[regime] = {
            "trades": len(rows),
            "win_rate_pct": str(Decimal(len(wins)) / len(rows) * 100),
            "net_pnl": str(sum(values, Decimal(0))),
            "profit_factor": (
                str(sum(wins, Decimal(0)) / sum(losses, Decimal(0))) if losses else
                str(Decimal("Infinity")) if wins else None
            ),
        }
    return result
