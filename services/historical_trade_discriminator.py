"""Research-only single-indicator win/loss discriminator for historical replay.

The threshold is selected on chronological training/validation trades and is
accepted only when it passes a later untouched holdout. Missing feature values
are retained by the candidate filter so missing data cannot inflate rejection.
This is a trade-level diagnostic, not a portfolio re-simulation or entry rule.
"""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
import random


IST = ZoneInfo("Asia/Kolkata")
MINIMUM_TOTAL_TRADES = 150
MINIMUM_TRADING_SESSIONS = 15
MINIMUM_TRAINING_TRADES = 30
MINIMUM_VALIDATION_TRADES = 20
MINIMUM_HOLDOUT_TRADES = 20
MINIMUM_CLASS_TRADES_PER_SPLIT = 5
MINIMUM_FEATURE_COVERAGE = 0.90
MINIMUM_TRADE_RETENTION = 0.80
MINIMUM_WIN_RETENTION = 0.80
MINIMUM_HOLDOUT_SEPARATION_MARGIN = 0.10
MAXIMUM_THRESHOLDS_PER_FEATURE = 60
BOOTSTRAP_SAMPLES = 1000
BOOTSTRAP_SEED = 1729


def _number(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return float(parsed) if parsed.is_finite() else None


def _timestamp(value):
    if value is None:
        return None
    try:
        numeric = float(value)
        if numeric > 0:
            return int(numeric / 1000) if numeric > 10_000_000_000 else int(numeric)
    except (TypeError, ValueError, OverflowError):
        pass
    try:
        return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp())
    except (TypeError, ValueError, OverflowError):
        return None


def _entry_features(trade):
    snapshot = trade.get("entry_parameter_snapshot")
    if not isinstance(snapshot, dict):
        return {}
    indicators = snapshot.get("indicators") or {}
    setup = snapshot.get("setup_window") or {}
    context = snapshot.get("point_in_time_context") or {}
    signal = snapshot.get("signal") or {}
    if not all(isinstance(item, dict) for item in (indicators, setup, context, signal)):
        return {}

    features = {}

    def add(label, value):
        parsed = _number(value)
        if parsed is not None:
            features[label] = parsed

    add("ADX14 (15m)", indicators.get("adx15"))
    add("RVOL20 (5m)", indicators.get("rvol_per_bar"))
    add("Time-of-day RVOL", context.get("time_of_day_rvol", indicators.get("rvol")))
    add("Impulse bars", setup.get("impulse_bars"))
    add("Pullback bars", setup.get("pullback_bars"))
    add("Relative strength", context.get("relative_strength"))
    add("ADR %", context.get("adr_pct"))
    add("Opening gap %", context.get("gap_pct"))
    add("India VIX", context.get("india_vix"))
    add("Market breadth %", context.get("breadth_pct"))

    entry = _number(signal.get("entry_reference", trade.get("entry")))
    ema = _number(indicators.get("ema20"))
    atr = _number(indicators.get("atr14"))
    vwap = _number(indicators.get("vwap"))
    if entry is not None and entry > 0 and ema is not None:
        add("Entry distance from EMA20 %", (entry / ema - 1.0) * 100.0 if ema > 0 else None)
    if entry is not None and entry > 0 and atr is not None:
        add("ATR14 as % of entry", atr / entry * 100.0)
    if entry is not None and atr is not None and atr > 0 and vwap is not None:
        add("VWAP distance (ATR)", abs(entry - vwap) / atr)
        add("Signed VWAP displacement (ATR)", (entry - vwap) / atr)

    # Match setup evidence to the exact impulse/pullback window and side
    # selected by the signal. Do not take the first value from another window.
    selected_impulse = _number(setup.get("impulse_bars"))
    selected_pullback = _number(setup.get("pullback_bars"))
    selected_side = str(signal.get("side") or trade.get("side") or "").upper()
    for window in snapshot.get("setup_window_evidence") or []:
        if not isinstance(window, dict):
            continue
        if (
            _number(window.get("impulse_bars")) != selected_impulse
            or _number(window.get("pullback_bars")) != selected_pullback
        ):
            continue
        for attempt in window.get("attempts") or []:
            if not isinstance(attempt, dict) or str(attempt.get("side") or "").upper() != selected_side:
                continue
            retracement = _number(attempt.get("retracement"))
            if retracement is not None:
                add("Pullback retracement %", retracement * 100.0)
            trigger = attempt.get("trigger_evaluation") or {}
            if isinstance(trigger, dict):
                body = _number(trigger.get("body_fraction"))
                close_location = _number(trigger.get("close_location_fraction"))
                if body is not None:
                    add("Candle body %", body * 100.0)
                if close_location is not None:
                    add("Candle close location %", close_location * 100.0)
            break
        break
    return features


def _split_chronologically(rows):
    # Split by NSE session date, never by individual trade row, so trades
    # from the same session cannot leak across train/validation/holdout.
    by_session = {}
    for row in rows:
        session_date = datetime.fromtimestamp(
            row["entry_ts"], timezone.utc
        ).astimezone(IST).date()
        by_session.setdefault(session_date, []).append(row)
    dates = sorted(by_session)
    train_end = int(len(dates) * 0.60)
    validation_end = int(len(dates) * 0.80)
    training_dates = set(dates[:train_end])
    validation_dates = set(dates[train_end:validation_end])
    holdout_dates = set(dates[validation_end:])
    training = [row for row in rows if datetime.fromtimestamp(
        row["entry_ts"], timezone.utc
    ).astimezone(IST).date() in training_dates]
    validation = [row for row in rows if datetime.fromtimestamp(
        row["entry_ts"], timezone.utc
    ).astimezone(IST).date() in validation_dates]
    holdout = [row for row in rows if datetime.fromtimestamp(
        row["entry_ts"], timezone.utc
    ).astimezone(IST).date() in holdout_dates]

    # Purge trades whose exit overlaps the next partition's first entry.
    if validation:
        boundary = min(row["entry_ts"] for row in validation)
        training = [row for row in training if row["exit_ts"] < boundary]
    if holdout:
        boundary = min(row["entry_ts"] for row in holdout)
        validation = [row for row in validation if row["exit_ts"] < boundary]
    return training, validation, holdout

def _class_counts(rows):
    return {
        "trades": len(rows),
        "wins": sum(row["outcome"] == "WIN" for row in rows),
        "losses": sum(row["outcome"] == "LOSS" for row in rows),
        "breakeven": sum(row["outcome"] == "BREAKEVEN" for row in rows),
    }


def _evaluate(rows, feature, operator, threshold):
    if not rows:
        return None
    retained = []
    for row in rows:
        value = row["features"].get(feature)
        # Unknown values remain in the sample and are not filtered.
        passed = value is None or (value >= threshold if operator == ">=" else value <= threshold)
        if passed:
            retained.append(row)
    wins = [row for row in rows if row["outcome"] == "WIN"]
    losses = [row for row in rows if row["outcome"] == "LOSS"]
    retained_wins = [row for row in retained if row["outcome"] == "WIN"]
    retained_losses = [row for row in retained if row["outcome"] == "LOSS"]
    original_net = sum(row["net_pnl"] for row in rows) / len(rows)
    retained_net = sum(row["net_pnl"] for row in retained) / len(retained) if retained else None
    win_retention = len(retained_wins) / len(wins) if wins else None
    loss_filter = 1.0 - len(retained_losses) / len(losses) if losses else None
    return {
        "trade_retention_pct": len(retained) / len(rows) * 100.0,
        "winning_trades_retained_pct": win_retention * 100.0 if win_retention is not None else None,
        "losing_trades_filtered_pct": loss_filter * 100.0 if loss_filter is not None else None,
        "separation_margin": (loss_filter - (1.0 - win_retention)) if win_retention is not None and loss_filter is not None else None,
        "net_expectancy_before": original_net,
        "net_expectancy_after": retained_net,
        "net_expectancy_delta": retained_net - original_net if retained_net is not None else None,
        "trades_before": len(rows),
        "trades_after": len(retained),
        "wins_before": len(wins),
        "wins_after": len(retained_wins),
        "losses_before": len(losses),
        "losses_after": len(retained_losses),
    }


def _passes_constraints(metrics):
    return bool(
        metrics
        and metrics["trade_retention_pct"] >= MINIMUM_TRADE_RETENTION * 100.0
        and metrics["winning_trades_retained_pct"] is not None
        and metrics["winning_trades_retained_pct"] >= MINIMUM_WIN_RETENTION * 100.0
        and metrics["losing_trades_filtered_pct"] is not None
        and metrics["separation_margin"] is not None
        and metrics["separation_margin"] > 0
        and metrics["net_expectancy_delta"] is not None
        and metrics["net_expectancy_delta"] > 0
    )


def _threshold_candidates(rows, feature):
    values = sorted({
        row["features"][feature]
        for row in rows if feature in row["features"]
    })
    if len(values) < 2:
        return []
    if len(values) > MAXIMUM_THRESHOLDS_PER_FEATURE + 1:
        selected = []
        for index in range(1, MAXIMUM_THRESHOLDS_PER_FEATURE + 1):
            position = round(index * (len(values) - 1) / (MAXIMUM_THRESHOLDS_PER_FEATURE + 1))
            selected.append(values[position])
        values = sorted(set(selected))
    return [(left + right) / 2.0 for left, right in zip(values, values[1:]) if left < right]


def _bootstrap_margin_interval(rows, feature, operator, threshold):
    wins = [row for row in rows if row["outcome"] == "WIN"]
    losses = [row for row in rows if row["outcome"] == "LOSS"]
    if len(wins) < MINIMUM_CLASS_TRADES_PER_SPLIT or len(losses) < MINIMUM_CLASS_TRADES_PER_SPLIT:
        return None
    rng = random.Random(BOOTSTRAP_SEED)
    margins = []
    for _ in range(BOOTSTRAP_SAMPLES):
        sampled_wins = [wins[rng.randrange(len(wins))] for _ in wins]
        sampled_losses = [losses[rng.randrange(len(losses))] for _ in losses]
        win_filter = sum(
            1 for row in sampled_wins
            if row["features"].get(feature) is not None
            and not (row["features"][feature] >= threshold if operator == ">=" else row["features"][feature] <= threshold)
        ) / len(sampled_wins)
        loss_filter = sum(
            1 for row in sampled_losses
            if row["features"].get(feature) is not None
            and not (row["features"][feature] >= threshold if operator == ">=" else row["features"][feature] <= threshold)
        ) / len(sampled_losses)
        margins.append(loss_filter - win_filter)
    margins.sort()
    return {
        "lower_95_pct": margins[int(0.025 * (len(margins) - 1))] * 100.0,
        "upper_95_pct": margins[int(0.975 * (len(margins) - 1))] * 100.0,
    }


def analyze_single_best_discriminator(trades):
    """Return one validated feature/threshold or an explicit no-result state."""
    rows = []
    for trade in trades or []:
        if not isinstance(trade, dict) or trade.get("exit_timestamp") is None:
            continue
        net = _number(trade.get("net_pnl"))
        entry_ts = _timestamp(trade.get("entry_timestamp"))
        exit_ts = _timestamp(trade.get("exit_timestamp"))
        if net is None or entry_ts is None or exit_ts is None or exit_ts < entry_ts:
            continue
        outcome = "WIN" if net > 0 else "LOSS" if net < 0 else "BREAKEVEN"
        rows.append({
            "entry_ts": entry_ts, "exit_ts": exit_ts,
            "net_pnl": net, "outcome": outcome,
            "features": _entry_features(trade),
        })
    rows.sort(key=lambda row: (row["entry_ts"], row["exit_ts"]))

    base = {
        "status": "INSUFFICIENT_DATA",
        "minimum_trade_retention_pct": MINIMUM_TRADE_RETENTION * 100.0,
        "method": "CHRONOLOGICAL_TRAIN_VALIDATION_UNTOUCHED_HOLDOUT",
        "sample_counts": _class_counts(rows),
    }
    if len(rows) < MINIMUM_TOTAL_TRADES:
        base["reason"] = "INSUFFICIENT_CLOSED_TRADES"
        return base

    session_dates = {
        datetime.fromtimestamp(row["entry_ts"], timezone.utc).astimezone(IST).date()
        for row in rows
    }
    if len(session_dates) < MINIMUM_TRADING_SESSIONS:
        base["reason"] = "INSUFFICIENT_DISTINCT_NSE_SESSIONS"
        return base
    training, validation, holdout = _split_chronologically(rows)
    base["split_counts"] = {
        "training": _class_counts(training),
        "validation": _class_counts(validation),
        "holdout": _class_counts(holdout),
    }
    if (
        len(training) < MINIMUM_TRAINING_TRADES
        or len(validation) < MINIMUM_VALIDATION_TRADES
        or len(holdout) < MINIMUM_HOLDOUT_TRADES
        or any(_class_counts(part)[label] < MINIMUM_CLASS_TRADES_PER_SPLIT
               for part in (training, validation, holdout) for label in ("wins", "losses"))
    ):
        base["reason"] = "INSUFFICIENT_CHRONOLOGICAL_SPLIT_OR_CLASS_COVERAGE"
        return base

    # Feature availability is decided from training data only; holdout
    # availability must not influence which candidate features are searched.
    feature_names = sorted({
        name for row in training for name in row["features"]
    })
    candidates = []
    for feature in feature_names:
        coverage = sum(feature in row["features"] for row in training) / len(training)
        if coverage < MINIMUM_FEATURE_COVERAGE:
            continue
        for threshold in _threshold_candidates(training, feature):
            for operator in (">=", "<="):
                training_metrics = _evaluate(training, feature, operator, threshold)
                if not _passes_constraints(training_metrics):
                    continue
                validation_metrics = _evaluate(validation, feature, operator, threshold)
                if not _passes_constraints(validation_metrics):
                    continue
                candidates.append({
                    "feature": feature, "operator": operator, "threshold": threshold,
                    "coverage_pct": coverage * 100.0,
                    "training": training_metrics, "validation": validation_metrics,
                })
    if not candidates:
        base["status"] = "NO_RELIABLE_DISCRIMINATOR"
        base["reason"] = "NO_THRESHOLD_PASSED_TRAINING_AND_VALIDATION_WITH_80_PERCENT_RETENTION"
        return base

    candidates.sort(key=lambda item: (
        item["validation"]["separation_margin"],
        item["validation"]["net_expectancy_delta"],
        item["validation"]["winning_trades_retained_pct"],
        item["validation"]["trade_retention_pct"],
        item["coverage_pct"],
    ), reverse=True)
    selected = candidates[0]
    holdout_metrics = _evaluate(
        holdout, selected["feature"], selected["operator"], selected["threshold"]
    )
    confidence = _bootstrap_margin_interval(
        holdout, selected["feature"], selected["operator"], selected["threshold"]
    )
    if not _passes_constraints(holdout_metrics):
        base["status"] = "NO_RELIABLE_DISCRIMINATOR"
        base["reason"] = "SELECTED_THRESHOLD_FAILED_UNTOUCHED_HOLDOUT"
        return base
    if holdout_metrics["separation_margin"] < MINIMUM_HOLDOUT_SEPARATION_MARGIN:
        base["status"] = "NO_RELIABLE_DISCRIMINATOR"
        base["reason"] = "HOLDOUT_SEPARATION_EFFECT_TOO_SMALL"
        return base
    if confidence is None or confidence["lower_95_pct"] <= 0:
        base["status"] = "NO_RELIABLE_DISCRIMINATOR"
        base["reason"] = "HOLDOUT_SEPARATION_CONFIDENCE_INTERVAL_INCLUDES_ZERO"
        return base

    return {
        **base,
        "status": "VALIDATED",
        "reason": "ONE_FEATURE_THRESHOLD_PASSED_CHRONOLOGICAL_HOLDOUT",
        "feature": selected["feature"],
        "operator": selected["operator"],
        "threshold": selected["threshold"],
        "feature_coverage_pct": selected["coverage_pct"],
        "validation": selected["validation"],
        "holdout": holdout_metrics,
        "holdout_separation_margin_95_ci_pct": confidence,
        "validation_candidates_tested": len(candidates),
        "conclusion": (
            f'{selected["feature"]} {selected["operator"]} {selected["threshold"]:.6g} '
            "is the strongest validated single-indicator discriminator in this replay."
        ),
    }
