"""Live paper-ledger diagnostics; unavailable telemetry never becomes fabricated input."""
from decimal import Decimal, InvalidOperation
import json

from core.database import connect
from core.time_utils import parse_utc_datetime
from services.paper_performance import paper_performance


def current_strategy_health(*, minimum_trades=50):
    """Report ledger-derived metrics without inventing missing monitoring telemetry."""
    with connect() as db:
        rows = db.execute(
            """SELECT symbol, side, quantity, entry_price, initial_stop_loss,
                      net_pnl, closed_at
               FROM positions
               WHERE status='CLOSED' AND strategy_managed=1
               ORDER BY closed_at ASC"""
        ).fetchall()
        decisions = db.execute(
            """SELECT event_type, payload FROM journal
               WHERE event_type IN ('STRATEGY_SCAN_DECISION', 'PAPER_ORDER_FILLED')"""
        ).fetchall()

    timestamp_errors = 0
    ordered = []
    for row in rows:
        try:
            ordered.append((parse_utc_datetime(row["closed_at"]), row))
        except (TypeError, ValueError, OverflowError):
            timestamp_errors += 1
    ordered.sort(key=lambda item: item[0])

    rejects = accepted = 0
    for event in decisions:
        try:
            payload = json.loads(event["payload"])
            if event["event_type"] == "STRATEGY_SCAN_DECISION" and payload.get("status") == "ENTRY_REJECTED":
                rejects += 1
            elif event["event_type"] == "PAPER_ORDER_FILLED" and payload.get("strategy_managed") is True:
                accepted += 1
        except (TypeError, ValueError):
            rejects += 1

    trades = []
    long_trades = []
    short_trades = []
    starting_capital_text = paper_performance().get("starting_capital")
    starting_capital = Decimal(starting_capital_text) if starting_capital_text is not None else None
    equity = starting_capital if starting_capital is not None else Decimal("0")
    peak = equity
    max_drawdown = Decimal("0")

    for _, row in ordered:
        try:
            entry = Decimal(str(row["entry_price"]))
            stop = Decimal(str(row["initial_stop_loss"] or row["entry_price"]))
            quantity = int(row["quantity"])
            pnl = Decimal(str(row["net_pnl"] or "0"))
        except (InvalidOperation, TypeError, ValueError, OverflowError):
            continue
        risk = abs(entry - stop) * quantity
        if risk <= 0:
            continue
        r_multiple = pnl / risk
        trades.append(r_multiple)
        (long_trades if row["side"] == "LONG" else short_trades).append(r_multiple)
        equity += pnl
        peak = max(peak, equity)
        if peak > 0:
            max_drawdown = max(max_drawdown, (peak - equity) / peak * 100)

    observations = len(trades)
    rejection_rate = Decimal(rejects) / Decimal(max(1, rejects + accepted))
    expectancy = sum(trades, Decimal("0")) / observations if observations else Decimal("0")
    wins = sum((value for value in trades if value > 0), Decimal("0"))
    losses = -sum((value for value in trades if value < 0), Decimal("0"))
    profit_factor = wins / losses if losses else (Decimal("999") if wins else Decimal("0"))

    # Regime, signal-frequency baseline, execution slippage and validated data
    # quality are not persisted telemetry. Do not pass made-up neutral values
    # into the degradation classifier; keep this diagnostic explicitly WATCH.
    limitations = [
        "No persisted regime attribution",
        "No observed execution slippage series",
        "Signal frequency baseline is not yet persisted",
        "Expected drawdown baseline is provisional",
        "Current feed-quality evidence is not part of this ledger snapshot",
    ]
    if timestamp_errors:
        limitations.insert(0, "Closed-trade timestamps are invalid or missing")

    return {
        "strategy_health": "WATCH",
        "entries_allowed": False,
        "risk_increase_allowed": False,
        "reason": "REQUIRED_MONITORING_TELEMETRY_UNAVAILABLE",
        "observations": observations,
        "minimum_trades": minimum_trades,
        "closed_strategy_trades": observations,
        "entry_rejection_events": rejects,
        "accepted_strategy_entries": accepted,
        "rejection_rate": str(rejection_rate),
        "rolling_expectancy_r": str(expectancy),
        "rolling_profit_factor": str(profit_factor),
        "long_expectancy_r": str(sum(long_trades, Decimal("0")) / len(long_trades)) if long_trades else "0",
        "short_expectancy_r": str(sum(short_trades, Decimal("0")) / len(short_trades)) if short_trades else "0",
        "closed_trade_timestamp_errors": timestamp_errors,
        "account_equity_from_starting_capital": str(equity) if starting_capital is not None else None,
        "paper_capital_configured": starting_capital is not None,
        "max_observed_drawdown_pct": str(max_drawdown),
        "diagnostic_limitations": limitations,
    }
