from decimal import Decimal
import json
from core.database import connect
from services.paper_risk_config import get_starting_capital


def is_test_or_demo_trade(trade):
    """Identify explicitly named test/demo instruments without deleting audit history."""
    symbol = str(trade.get("symbol") or "").strip().upper()
    return symbol.startswith(("TEST-", "TEST_", "DEMO-", "DEMO_"))


def is_strategy_analytics_trade(trade):
    """Only count persisted strategy-managed trades with module evidence.

    Manual, legacy, and explicitly named test/demo trades remain in the audit
    history but are excluded from strategy-performance analytics.
    """
    return bool(trade.get("strategy_managed")) and bool(trade.get("module_scores")) and not is_test_or_demo_trade(trade)


def _persisted_starting_capital(db):
    """Initialize paper-account capital once; later .env edits cannot reset it."""
    row = db.execute(
        "SELECT value FROM app_state WHERE key='paper_account_starting_capital'"
    ).fetchone()
    if row:
        return Decimal(str(row["value"]))
    configured = get_starting_capital()
    if configured is None:
        return None
    value = format(configured, "f")
    db.execute(
        "INSERT INTO app_state(key,value) VALUES('paper_account_starting_capital',?)",
        (value,),
    )
    return configured


def summarize_trades(trades, starting_capital=None):
    """Summarize the real paper account; explicitly named test/demo rows stay audit-only."""
    all_trades = list(trades)
    account_trades = [t for t in all_trades if not is_test_or_demo_trade(t)]
    closed = [t for t in account_trades if t.get("status") == "CLOSED"]
    net_values = [Decimal(str(t.get("net_pnl") or "0")) for t in closed]
    total_profit = sum((p for p in net_values if p > 0), Decimal("0"))
    total_loss = sum((-p for p in net_values if p < 0), Decimal("0"))
    net_pnl = total_profit - total_loss
    winning_trades = sum(1 for p in net_values if p > 0)
    cost_rows=[]
    unknown_cost_rows=0
    for trade in closed:
        try:
            details=json.loads(trade.get("costs_json") or "")
            cost_rows.append(Decimal(str(details["total_charges"])))
        except (TypeError,ValueError,KeyError):
            unknown_cost_rows+=1
    win_rate = (Decimal(winning_trades) / Decimal(len(closed)) * 100) if closed else Decimal("0")
    if starting_capital is None:
        starting_capital = get_starting_capital()
    return {
        "starting_capital": str(starting_capital) if starting_capital is not None else None,
        "balance": str(starting_capital + net_pnl) if starting_capital is not None else None,
        "capital_configured": starting_capital is not None,
        "net_pnl": str(net_pnl),
        "recorded_total_charges": str(sum(cost_rows, Decimal("0"))),
        "closed_trades_with_itemised_costs": len(cost_rows),
        "closed_trades_with_legacy_or_unknown_costs": unknown_cost_rows,
        "total_profit": str(total_profit),
        "total_loss": str(total_loss),
        "total_trades": len(account_trades),
        "closed_trades": len(closed),
        "open_trades": len(account_trades) - len(closed),
        "winning_trades": winning_trades,
        "losing_trades": sum(1 for p in net_values if p < 0),
        "breakeven_trades": sum(1 for p in net_values if p == 0),
        "win_rate": str(win_rate.quantize(Decimal("0.01"))),
        "win_rate_basis": "closed non-test paper trades only",
        "excluded_test_demo_trades": len(all_trades) - len(account_trades),
        "audit_trade_count": len(all_trades),
        "account_type": "PAPER",
    }


def paper_performance():
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            starting_capital = _persisted_starting_capital(db)
            rows = db.execute(
                "SELECT symbol, status, net_pnl, costs_json FROM positions ORDER BY opened_at"
            ).fetchall()
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
    return summarize_trades(
        [dict(row) for row in rows], starting_capital=starting_capital
    )
