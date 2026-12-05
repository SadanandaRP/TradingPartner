from decimal import Decimal

from services.paper_performance import STARTING_CAPITAL, summarize_trades


def test_empty_paper_account_starts_at_five_thousand():
    result = summarize_trades([])
    assert Decimal(result["starting_capital"]) == Decimal("5000")
    assert Decimal(result["balance"]) == Decimal("5000")
    assert result["total_trades"] == 0
    assert result["win_rate"] == "0.00"


def test_performance_uses_closed_trade_net_pnl_only():
    trades = [
        {"status": "CLOSED", "net_pnl": "100"},
        {"status": "CLOSED", "net_pnl": "-40"},
        {"status": "CLOSED", "net_pnl": "0"},
        {"status": "OPEN", "net_pnl": None},
    ]
    result = summarize_trades(trades)
    assert Decimal(result["total_profit"]) == Decimal("100")
    assert Decimal(result["total_loss"]) == Decimal("40")
    assert Decimal(result["net_pnl"]) == Decimal("60")
    assert Decimal(result["balance"]) == Decimal("5060")
    assert result["total_trades"] == 4
    assert result["closed_trades"] == 3
    assert result["open_trades"] == 1
    assert result["winning_trades"] == 1
    assert result["losing_trades"] == 1
    assert result["breakeven_trades"] == 1
    assert result["win_rate"] == "33.33"
