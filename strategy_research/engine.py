"""Historical research orchestration; all market inputs are completed FYERS candles."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone, time
from decimal import Decimal
from zoneinfo import ZoneInfo

from core.time_utils import candle_is_complete
from services.exchange_calendar import load_nse_holidays
from strategy_research.history_provider import fetch_research_history
from services.historical_validation import (
    filter_nse_session_candles, generate_point_in_time_signals,
    regime_breakdown, parameter_sensitivity, _historical_two_r_outcomes,
)
from services.backtest import simulate_trades
from services.paper_risk_config import historical_simulation_kwargs
from services.scanner import load_instrument_tick_sizes
from services.market_data import WATCHLIST, MarketDataUnavailable

IST = ZoneInfo("Asia/Kolkata")
PERIODS = {"1M": 20, "3M": 60, "6M": 120, "1Y": 252}


def _iso(epoch):
    return datetime.fromtimestamp(int(epoch), timezone.utc).astimezone(IST).isoformat()


def _replay_reconciliation(replay_diagnostics, symbols, expected_bars_per_symbol):
    """Require every requested decision bar to have one terminal disposition."""
    per_symbol = replay_diagnostics.get("per_symbol_evaluation") or {}
    expected_symbols = set(symbols)
    if set(per_symbol) != expected_symbols:
        return False, {
            "expected_symbols": len(expected_symbols),
            "accounted_symbols": len(set(per_symbol) & expected_symbols),
            "missing_symbols": sorted(expected_symbols - set(per_symbol)),
            "unexpected_symbols": sorted(set(per_symbol) - expected_symbols),
        }
    failures = {}
    for symbol in symbols:
        item = per_symbol[symbol]
        seen = int(item.get("evaluation_bars_seen", 0))
        accounted = int(item.get("accounted", 0))
        if seen != expected_bars_per_symbol or accounted != seen:
            failures[symbol] = {
                "expected_bars": expected_bars_per_symbol,
                "seen_bars": seen,
                "accounted_bars": accounted,
                "unaccounted_bars": seen - accounted,
            }
    expected_total = len(symbols) * expected_bars_per_symbol
    seen_total = int(replay_diagnostics.get("evaluation_bars_seen", 0))
    accounted_total = int(replay_diagnostics.get("candidate_funnel", {}).get("evaluation_bars_accounted", 0))
    ok = (
        not failures
        and seen_total == expected_total
        and accounted_total == expected_total
        and int(replay_diagnostics.get("candidate_funnel", {}).get("evaluation_bars_unaccounted", -1)) == 0
    )
    return ok, {
        "expected_evaluation_bars": expected_total,
        "evaluation_bars_seen": seen_total,
        "evaluation_bars_accounted": accounted_total,
        "evaluation_bars_unaccounted": seen_total - accounted_total,
        "per_symbol_failures": failures,
    }


def _json_safe(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def run_research(period, progress=None, cancelled=None):
    """Run an isolated point-in-time replay for 1/3/6/12 months.

    The requested number is a trading-session target. FYERS may return less
    intraday history than requested; coverage is measured and never fabricated.
    """
    if period not in PERIODS:
        raise ValueError("period must be one of 1M, 3M, 6M, 1Y")
    sessions_target = PERIODS[period]
    now = datetime.now(timezone.utc)
    today = now.astimezone(IST).date()
    # FYERS request windows are calendar days, while PERIODS are trading
    # sessions. Include the requested evaluation sessions, 21 daily warm-up
    # sessions, and a two-week holiday/weekend buffer; never pad missing bars.
    required_daily_candles = sessions_target + 21
    history_request_days = ((required_daily_candles * 7) + 4) // 5 + 14

    def update(stage, pct, detail):
        if progress:
            progress({"stage": stage, "progress": pct, "detail": detail})

    def check_cancel():
        if cancelled and cancelled():
            raise RuntimeError("RESEARCH_CANCELLED")

    update("PRECHECK", 1, "Checking safe research window and verified instrument metadata")
    from services.deferred_research_scheduler import should_stop_research
    if should_stop_research():
        raise RuntimeError("NSE_MARKET_OPEN_RESEARCH_PAUSED")
    master = load_instrument_tick_sizes()
    if not master.get("valid"):
        raise RuntimeError("VERIFIED_FYERS_INSTRUMENT_MASTER_UNAVAILABLE")
    calendar = load_nse_holidays()
    if not calendar.get("available"):
        raise RuntimeError("VERIFIED_NSE_HOLIDAY_CALENDAR_UNAVAILABLE")
    holidays = calendar["holidays"]

    symbols = list(WATCHLIST)
    daily, intraday = {}, {}
    failures = {"daily": {}, "intraday_5m": {}}
    integrity = {"daily": {}, "intraday_5m": {}}
    total_requests = len(symbols) * 2 + 1
    done = 0

    for symbol in symbols:
        check_cancel()
        if should_stop_research():
            raise RuntimeError("NSE_MARKET_OPEN_RESEARCH_PAUSED")
        update("DAILY_HISTORY", 3 + int(done / total_requests * 45),
               f"Loading daily candles: {symbol}")
        try:
            rows, integrity["daily"][symbol] = fetch_research_history(
                symbol, "D", history_request_days, use_cache=True,
                budget_wait_seconds=65,
            )
            daily[symbol] = [
                row for row in rows
                if datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date() < today
            ]
        except MarketDataUnavailable as exc:
            failures["daily"][symbol] = str(exc)[:300]
            daily[symbol] = []
        done += 1

    for symbol in symbols:
        check_cancel()
        if should_stop_research():
            raise RuntimeError("NSE_MARKET_OPEN_RESEARCH_PAUSED")
        update("INTRADAY_HISTORY", 48 + int(done / total_requests * 38),
               f"Loading completed 5-minute candles: {symbol}")
        try:
            rows, integrity["intraday_5m"][symbol] = fetch_research_history(
                symbol, "5", history_request_days, use_cache=True,
                budget_wait_seconds=65,
            )
            intraday[symbol] = [
                row for row in rows
                if candle_is_complete(row["timestamp"], 300, now=now)
            ]
        except MarketDataUnavailable as exc:
            failures["intraday_5m"][symbol] = str(exc)[:300]
            intraday[symbol] = []
        done += 1

    check_cancel()
    intraday, session_filter = filter_nse_session_candles(intraday, holidays)
    available_sessions = sorted({
        datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date()
        for rows in intraday.values() for row in rows
    })
    from services.exchange_calendar import is_nse_trading_day
    local_now = now.astimezone(IST)
    latest_expected_session = (
        today if is_nse_trading_day(today, holidays)
        and local_now.time().replace(tzinfo=None) >= time(15, 30)
        else today - timedelta(days=1)
    )
    evaluation_sessions = []
    cursor = latest_expected_session
    while len(evaluation_sessions) < sessions_target:
        if is_nse_trading_day(cursor, holidays):
            evaluation_sessions.append(cursor)
        cursor -= timedelta(days=1)
    evaluation_sessions.sort()
    # Daily candles for the current session are intentionally excluded from
    # the point-in-time daily input. If today's intraday session is evaluated,
    # only the previous target-1 evaluation sessions plus 21 warm-up sessions
    # can be required from the daily provider.
    daily_coverage_end = evaluation_sessions[-1] if evaluation_sessions else today - timedelta(days=1)
    if evaluation_sessions and daily_coverage_end == today:
        daily_coverage_end = today - timedelta(days=1)
        required_daily_candles -= 1
    evaluation_session_set = set(evaluation_sessions)
    covered_calendar_years = set()
    if calendar.get("calendar_year") is not None:
        covered_calendar_years.add(int(calendar["calendar_year"]))
    covered_calendar_years.update(
        int(str(day)[:4]) for day in holidays
        if len(str(day)) >= 4 and str(day)[:4].isdigit()
    )
    required_calendar_years = (
        set(range(evaluation_sessions[0].year, evaluation_sessions[-1].year + 1))
        if evaluation_sessions else set()
    )
    missing_calendar_years = sorted(required_calendar_years - covered_calendar_years)
    observed_evaluation_sessions = [
        day for day in evaluation_sessions if day in set(available_sessions)
    ]
    evaluation_start = evaluation_sessions[0] if evaluation_sessions else None
    # Keep pre-window candles as indicator/context warm-up. Only score signals
    # whose trigger timestamps fall inside the selected evaluation window.
    update("INDEX_CONTEXT", 88, "Loading NIFTY50 completed daily context")
    try:
        index_raw, index_history_integrity = fetch_research_history(
            "NSE:NIFTY50-INDEX", "D", history_request_days,
            use_cache=True, budget_wait_seconds=65,
        )
        index_daily = [
            row for row in index_raw
            if datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date() < today
        ]
    except MarketDataUnavailable as exc:
        index_daily = []
        index_history_integrity = {
            "source": "UNAVAILABLE",
            "failure": str(exc)[:250],
        }

    check_cancel()
    coverage = {}
    incomplete_symbols = []
    required_daily_dates = []
    if evaluation_sessions:
        cursor = daily_coverage_end
        while len(required_daily_dates) < required_daily_candles:
            if is_nse_trading_day(cursor, holidays):
                required_daily_dates.append(cursor)
            cursor -= timedelta(days=1)
        required_daily_dates.sort()
    index_daily_dates = {
        datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date()
        for row in index_daily
    }
    index_daily_missing_dates = [
        day.isoformat() for day in required_daily_dates if day not in index_daily_dates
    ]
    index_daily_complete = (
        len(index_daily) >= required_daily_candles and not index_daily_missing_dates
    )
    for symbol in symbols:
        rows = intraday.get(symbol, [])
        evaluation_rows = [
            row for row in rows
            if datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date()
            in evaluation_session_set
        ]
        evaluation_rows_by_day = {}
        for row in evaluation_rows:
            row_day = datetime.fromtimestamp(
                int(row["timestamp"]), timezone.utc
            ).astimezone(IST).date()
            evaluation_rows_by_day.setdefault(row_day, set()).add(
                int(row["timestamp"])
            )
        symbol_sessions = set(evaluation_rows_by_day)
        daily_dates = {
            datetime.fromtimestamp(int(row["timestamp"]), timezone.utc).astimezone(IST).date()
            for row in daily.get(symbol, [])
        }
        missing_daily_dates = [
            day.isoformat() for day in required_daily_dates if day not in daily_dates
        ]
        missing_5m_candles = 0
        sessions_with_5m_gaps = []
        gap_samples = []
        for session_day in evaluation_sessions:
            session_start = datetime.combine(session_day, time(9, 15), tzinfo=IST)
            expected_stamps = {
                int((session_start + timedelta(minutes=5 * index)).timestamp())
                for index in range(75)
            }
            observed_stamps = evaluation_rows_by_day.get(session_day, set())
            missing_stamps = sorted(expected_stamps - observed_stamps)
            if missing_stamps:
                missing_5m_candles += len(missing_stamps)
                sessions_with_5m_gaps.append(session_day.isoformat())
                if len(gap_samples) < 12:
                    gap_samples.append({
                        "session_date": session_day.isoformat(),
                        "missing_count": len(missing_stamps),
                        "first_missing_timestamp": missing_stamps[0],
                        "last_missing_timestamp": missing_stamps[-1],
                    })
        daily_count = len(daily.get(symbol, []))
        symbol_complete = (
            len(symbol_sessions) >= sessions_target
            and daily_count >= required_daily_candles
            and not missing_daily_dates
            and missing_5m_candles == 0
        )
        if not symbol_complete:
            incomplete_symbols.append(symbol)
        coverage[symbol] = {
            "daily_candles": daily_count,
            "required_daily_candles": required_daily_candles,
            "missing_daily_sessions": missing_daily_dates,
            "five_minute_candles": len(rows),
            "evaluation_5m_candles": len(evaluation_rows),
            "evaluation_sessions": len(symbol_sessions),
            "required_evaluation_sessions": sessions_target,
            "missing_evaluation_5m_candles": missing_5m_candles,
            "sessions_with_5m_gaps": sessions_with_5m_gaps,
            "gap_samples": gap_samples,
            "intraday_continuity": "GAP_FREE" if missing_5m_candles == 0 else "UNRESOLVED_GAPS",
            "first_5m": _iso(rows[0]["timestamp"]) if rows else None,
            "first_evaluation_5m": _iso(evaluation_rows[0]["timestamp"]) if evaluation_rows else None,
            "last_5m": _iso(rows[-1]["timestamp"]) if rows else None,
            "status": "AVAILABLE" if symbol_complete else "PARTIAL",
            "daily_failure": failures["daily"].get(symbol),
            "intraday_failure": failures["intraday_5m"].get(symbol),
        }
    coverage_complete = (
        len(observed_evaluation_sessions) >= sessions_target
        and not incomplete_symbols and index_daily_complete
        and not missing_calendar_years
    )
    # Replay is permitted only after the complete requested data set has
    # passed coverage validation. Partial input produces a coverage report,
    # never misleading zero-trade strategy conclusions.
    if coverage_complete:
        check_cancel()
        update("POINT_IN_TIME_REPLAY", 90,
               "Evaluating completed candles with prefix-only historical inputs")
        replay = generate_point_in_time_signals(
            intraday, daily, master["tick_sizes"], index_daily, minimum_score=70,
            evaluation_session_dates=[day.isoformat() for day in evaluation_sessions],
        )
        evaluation_replay_signals = [
            row for row in replay.get("signals", [])
            if datetime.fromtimestamp(
                int(row["timestamp"]), timezone.utc
            ).astimezone(IST).date() in evaluation_session_set
        ]
        score_threshold_counts = {
            str(threshold): sum(
                1 for row in evaluation_replay_signals
                if Decimal(str(row.get("score", 0))) >= Decimal(str(threshold))
            )
            for threshold in (70, 75, 80, 82)
        }
        replay_at_70 = {
            **replay,
            "signals": evaluation_replay_signals,
            "diagnostics": {
                **replay.get("diagnostics", {}),
                "signals": len(evaluation_replay_signals),
                "score_threshold_counts": score_threshold_counts,
                "candidate_funnel": {
                    **replay.get("diagnostics", {}).get("candidate_funnel", {}),
                    "signals_scoring_70": score_threshold_counts["70"],
                    "signals_scoring_75": score_threshold_counts["75"],
                    "signals_scoring_80": score_threshold_counts["80"],
                },
            },
        }
        signals = [
            row for row in evaluation_replay_signals
            if Decimal(str(row.get("score", 0))) >= Decimal("75")
        ]
        replay = {
            **replay_at_70,
            "signals": signals,
            "diagnostics": {
                **replay_at_70.get("diagnostics", {}),
                "signals": len(signals),
                "baseline_score": 75,
                "score_threshold_counts": score_threshold_counts,
            },
        }
        replay_diag = replay.get("diagnostics", {})
        replay_accounting_complete, replay_accounting = _replay_reconciliation(
            replay_diag, symbols, len(evaluation_sessions) * 75
        )
        replay_complete = (
            replay_diag.get("symbols_valid") == len(symbols)
            and replay_diag.get("symbols_requested") == len(symbols)
            and replay_accounting_complete
        )
        replay_diag["accounting"] = replay_accounting
        if not replay_complete:
            replay = {**replay, "diagnostics": {
                **replay_diag,
                "status": "BLOCKED_INCOMPLETE_REPLAY",
                "reason": "Replay did not validate every configured symbol and/or did not execute setup evaluations in the requested evaluation window.",
            }}
            signals = []
            trades = []
            rejected = []
            backtest = {"net_pnl_total": "0"}
            two_r_summary = {"status": "NOT_RUN_INCOMPLETE_REPLAY"}
        else:
            check_cancel()
            update("TRADE_SIMULATION", 95,
                   "Applying configured paper sizing, costs and historical exit model")
            research_entry_windows = ((time(9, 45), time(14, 45)),)
            backtest = simulate_trades(
                intraday, signals, **historical_simulation_kwargs(), fixed_cost="0",
                entry_windows=research_entry_windows,
            )
            trades = backtest.get("trades", [])
            rejected = backtest.get("rejected_signals", [])
            two_r_summary = _historical_two_r_outcomes(
                intraday, signals,
                slippage_per_share=str(
                    historical_simulation_kwargs().get("slippage_per_share", "0")
                ),
            )
    else:
        replay = {"diagnostics": {
            "status": "BLOCKED_INCOMPLETE_HISTORY",
            "signals": 0,
            "reason": "Required daily/5m/index coverage is incomplete; replay was not run.",
        }}
        signals = []
        trades = []
        rejected = []
        backtest = {"net_pnl_total": "0"}
        two_r_summary = {"status": "NOT_RUN_INCOMPLETE_HISTORY"}

    replay_at_70 = replay
    research_entry_windows = ((time(9, 45), time(14, 45)),)
    wins = [trade for trade in trades if Decimal(str(trade.get("net_pnl", 0))) > 0]
    net_rs = [Decimal(str(trade.get("realised_r", 0))) for trade in trades]
    total_net = Decimal(str(backtest.get("net_pnl_total", "0")))
    gross_values = [Decimal(str(trade.get("gross_pnl", 0))) for trade in trades]
    average_r = sum(net_rs, Decimal(0)) / len(net_rs) if net_rs else None
    sorted_r = sorted(net_rs)
    median_r = (
        sorted_r[len(sorted_r)//2] if len(sorted_r) % 2
        else (sorted_r[len(sorted_r)//2-1] + sorted_r[len(sorted_r)//2]) / 2
    ) if sorted_r else None
    final_replay_diag = replay.get("diagnostics", {})
    replay_accounting_complete, replay_accounting = _replay_reconciliation(
        final_replay_diag, symbols, len(evaluation_sessions) * 75
    ) if coverage_complete else (False, {})
    final_replay_diag["accounting"] = replay_accounting
    replay_complete = bool(
        coverage_complete
        and final_replay_diag.get("status") != "BLOCKED_INCOMPLETE_REPLAY"
        and final_replay_diag.get("symbols_valid") == len(symbols)
        and replay_accounting_complete
    )
    report_status = "COMPLETE" if coverage_complete and replay_complete else "PARTIAL"
    # Do not present recommendations from tiny samples as statistically supported.
    evidence_status = "INSUFFICIENT_EVIDENCE" if len(trades) < 30 else "REQUIRES_OUT_OF_SAMPLE_REVIEW"
    evidence_finding = (
        "Fewer than 30 closed trades; this sample cannot justify a production change."
        if len(trades) < 30 else
        "The sample is exploratory only; require a separate chronological holdout and robustness across symbols before changing production."
    )
    recommendations = [
        {"topic": topic, "status": evidence_status, "finding": evidence_finding,
         "sample_size": len(trades), "automatic_change": False}
        for topic in (
            "Entry-score threshold (70 / 75 / 80 / 82)",
            "Entry time windows and rejected-signal timing",
            "Market-regime performance",
            "Per-symbol and sector concentration",
            "Initial stop and trailing-stop lifecycle",
            "2R runway versus initial-stop outcome",
            "MFE / MAE / profit giveback and time-in-R",
        )
    ]
    result = {
        "status": report_status,
        "coverage_status": "COMPLETE" if coverage_complete else "PARTIAL",
        "coverage_complete": coverage_complete,
        "replay_complete": replay_complete,
        "coverage_shortfall_sessions": max(0, sessions_target - len(observed_evaluation_sessions)),
        "incomplete_symbols": incomplete_symbols,
        "period": period,
        "requested_trading_sessions": sessions_target,
        "history_request_days": history_request_days,
        "available_session_days": len(available_sessions),
        "evaluation_session_days": len(observed_evaluation_sessions),
        "expected_evaluation_session_days": len(evaluation_sessions),
        "evaluation_start_date": evaluation_start.isoformat() if evaluation_start else None,
        "evaluation_end_date": evaluation_sessions[-1].isoformat() if evaluation_sessions else None,
        "measurement_start": evaluation_start.isoformat() if evaluation_start else None,
        "measurement_end": max((x["last_5m"] for x in coverage.values() if x["last_5m"]), default=None),
        "universe": symbols,
        "universe_note": "Current configured WATCHLIST is replayed across the entire requested period; historical point-in-time index membership is unavailable.",
        "data": {"coverage_by_symbol": coverage, "history_failures": failures,
                 "history_integrity": integrity, "session_filter": session_filter,
                 "nifty_daily_candles": len(index_daily),
                 "nifty_daily_history_integrity": index_history_integrity,
                 "nifty_daily_coverage": {
                     "required_daily_candles": required_daily_candles,
                     "missing_sessions": index_daily_missing_dates,
                     "status": "AVAILABLE" if index_daily_complete else "PARTIAL",
                 },
                 "exchange_calendar_coverage": {
                     "required_years": sorted(required_calendar_years),
                     "covered_years": sorted(covered_calendar_years),
                     "missing_years": missing_calendar_years,
                     "status": "AVAILABLE" if not missing_calendar_years else "PARTIAL",
                 },
                 "coverage_note": "A report is COMPLETE only when the verified NSE holiday calendar covers every year in the evaluation window, the expected NSE evaluation sessions are present, every configured symbol has all 75 expected 5m bars in each session, and all required daily warm-up/evaluation sessions are present. Missing intervals are reported as gaps; provider history is never padded or synthesized."},
        "replay": _json_safe(replay.get("diagnostics", {})),
        "strategy_equivalence": {
            "status": "PARTIAL_NOT_PRODUCTION_EQUIVALENT",
            "score_threshold": "75-point baseline; 82-point score sensitivity is included, but production weak-regime activation is not reconstructed",
            "unavailable_historical_inputs": [
                "Intraday breadth and India VIX regime/hysteresis",
                "Point-in-time universe membership and synchronized sector-cap ranking",
                "Historical bid/ask, depth, executable liquidity and paper-guardian quote loop",
            ],
        },
        "signals": _json_safe(signals),
        "trades": _json_safe(trades),
        "rejected_signals": _json_safe(rejected),
        "metrics": {
            "signals": len(signals), "closed_trades": len(trades),
            "rejected_signals": len(rejected), "wins": len(wins),
            "losses": len(trades) - len(wins),
            "win_rate_pct": str(Decimal(len(wins)) * 100 / len(trades)) if trades else None,
            "net_pnl": str(total_net),
            "gross_pnl": str(sum(gross_values, Decimal(0))),
            "average_net_r": str(average_r) if average_r is not None else None,
            "median_net_r": str(median_r) if median_r is not None else None,
            "profit_factor": backtest.get("profit_factor") if trades else None,
            "max_drawdown_pct": backtest.get("max_drawdown_pct") if trades else None,
            "max_drawdown": backtest.get("max_drawdown_pct") if trades else None,
            "expectancy_net_r": backtest.get("expectancy_r") if trades else None,
        },
        "regimes": _json_safe(regime_breakdown(trades)),
        "two_r_before_initial_stop": _json_safe(two_r_summary),
        
        "sensitivity": _json_safe(
            parameter_sensitivity(
                intraday, daily, master["tick_sizes"], index_daily,
                replay_at_70=replay_at_70, entry_windows=research_entry_windows,
            ) if coverage_complete and replay_complete else {
                "status": "NOT_RUN_INCOMPLETE_REPLAY" if coverage_complete else "NOT_RUN_INCOMPLETE_HISTORY",
                "reason": "Parameter sensitivity is disabled until history coverage and replay completion checks pass.",
            }
        ),
        "execution_diagnostics": _json_safe({
            "open_at_end": backtest.get("open_at_end"),
            "unresolved_overnight": backtest.get("unresolved_overnight"),
            "signal_diagnostics": backtest.get("signal_diagnostics"),
            "cost_assumptions": backtest.get("cost_assumptions"),
            "warning": backtest.get("warning"),
            "equity_curve": backtest.get("equity_curve"),
        }),
        "out_of_sample_validation": {
            "status": "NOT_RUN",
            "reason": "This initial release reports the chronological replay and parameter sensitivity but does not yet run a separate walk-forward holdout. No production parameter recommendation is authorized.",
        },
        "recommendations": recommendations,
        "methodology": {
            "signal_engine": "Shared evaluate_setup point-in-time replay; this is not a full replay of the latest live scanner preparation/ranking pipeline.",
            "entry": "Research-only next-completed-5m-bar execution; continuous 09:45–14:45 entry window. This does not change live scanner or paper execution windows.",
            "exit": "OHLC replay applies the 10R trailing-calculation cap, outward tick rounding when verified tick size is available, and the minimum stop-improvement step max(0.25R, ₹0.15). It observes 5-minute bars, not the live 3-second quote/depth loop; stop-specific iterative cost solving, executable bid/ask, verified depth and clock-health behaviour are not reproduced. Exact paper-guardian lifecycle equivalence is NOT established.",
            "costs": "Configured historical per-share slippage and statutory charge model; historical bid/ask and market depth are unavailable.",
            "2r": "2R-before-initial-stop is a separate diagnostic, not a fixed take-profit. Slippage-only costs apply; statutory charges are not included.",
            "limits": ["No historical point-in-time universe membership", "No historical bid/ask or L2 depth",
                       "No production intraday breadth/VIX/regime hysteresis reconstruction",
                       "No synchronized historical cross-sectional ranking",
                       "No production paper guardian execution replay"],
        },
        "generated_at": datetime.now(IST).isoformat(),
    }
    update(
        "COMPLETE" if coverage_complete and replay_complete else "REPLAY_BLOCKED" if coverage_complete else "COVERAGE_BLOCKED",
        100,
        "History coverage and point-in-time replay completed." if coverage_complete and replay_complete
        else "History coverage passed, but replay diagnostics did not meet completion criteria; performance conclusions are blocked." if coverage_complete
        else "Coverage report completed; replay and sensitivity were blocked because history is incomplete.",
    )
    return _json_safe(result)
