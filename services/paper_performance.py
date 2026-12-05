from decimal import Decimal
from core.database import connect

STARTING_CAPITAL = Decimal("5000.00")


def is_strategy_analytics_trade(trade):
    """Only count persisted strategy-managed trades with module evidence.

    Manual, legacy, and explicitly named test/demo trades remain in the audit
    history but are excluded from strategy-performance analytics.
    """
    symbol = str(trade.get("symbol") or "").strip().upper()
    is_test_symbol = symbol.startswith(("TEST-", "TEST_", "DEMO-", "DEMO_"))
    return bool(trade.get("strategy_managed")) and bool(trade.get("module_scores")) and not is_test_symbol


def summarize_trades(trades):
    """Summarize realized paper results; open positions do not affect balance or win rate."""
    total_trades = len(trades)
    closed = [t for t in trades if t.get("status") == "CLOSED"]
    net_values = [Decimal(str(t.get("net_pnl") or "0")) for t in closed]
    total_profit = sum((p for p in net_values if p > 0), Decimal("0"))
    total_loss = sum((-p for p in net_values if p < 0), Decimal("0"))
    net_pnl = total_profit - total_loss
    winning_trades = sum(1 for p in net_values if p > 0)
    win_rate = (Decimal(winning_trades) / Decimal(len(closed)) * 100) if closed else Decimal("0")
    return {
        "starting_capital": str(STARTING_CAPITAL),
        "balance": str(STARTING_CAPITAL + net_pnl),
        "net_pnl": str(net_pnl),
        "total_profit": str(total_profit),
        "total_loss": str(total_loss),
        "total_trades": total_trades,
        "closed_trades": len(closed),
        "open_trades": total_trades - len(closed),
        "winning_trades": winning_trades,
        "losing_trades": sum(1 for p in net_values if p < 0),
        "breakeven_trades": sum(1 for p in net_values if p == 0),
        "win_rate": str(win_rate.quantize(Decimal("0.01"))),
        "win_rate_basis": "closed trades only",
        "account_type": "PAPER",
    }


def paper_performance():
    with connect() as db:
        rows = db.execute("SELECT status, net_pnl FROM positions ORDER BY opened_at").fetchall()
    return summarize_trades([dict(row) for row in rows])
