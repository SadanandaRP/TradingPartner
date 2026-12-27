from decimal import Decimal
import os
import sqlite3

import services.paper_performance as performance
from services.paper_performance import summarize_trades, is_strategy_analytics_trade


def test_empty_paper_account_uses_configured_capital():
    result = summarize_trades([])
    configured = Decimal(os.environ["PAPER_STARTING_CAPITAL"])
    assert Decimal(result["starting_capital"]) == configured
    assert Decimal(result["balance"]) == configured
    assert result["capital_configured"] is True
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
    assert Decimal(result["balance"]) == Decimal(os.environ["PAPER_STARTING_CAPITAL"]) + Decimal("60")
    assert result["total_trades"] == 4
    assert result["closed_trades"] == 3
    assert result["open_trades"] == 1
    assert result["winning_trades"] == 1
    assert result["losing_trades"] == 1
    assert result["breakeven_trades"] == 1
    assert result["win_rate"] == "33.33"


def test_strategy_analytics_excludes_manual_legacy_and_test_trades():
    assert is_strategy_analytics_trade({"symbol": "RELIANCE", "strategy_managed": True, "module_scores": {"momentum": 80}})
    assert not is_strategy_analytics_trade({"symbol": "RELIANCE", "strategy_managed": False, "module_scores": {"momentum": 80}})
    assert not is_strategy_analytics_trade({"symbol": "RELIANCE", "strategy_managed": True, "module_scores": {}})
    assert not is_strategy_analytics_trade({"symbol": "TEST-DEMO", "strategy_managed": True, "module_scores": {"momentum": 80}})
    assert not is_strategy_analytics_trade({"symbol": "DEMO-TRADE", "strategy_managed": True, "module_scores": {"momentum": 80}})


def test_test_demo_trades_remain_in_audit_but_do_not_change_paper_account():
    trades = [
        {"symbol": "RELIANCE", "status": "CLOSED", "net_pnl": "12.50"},
        {"symbol": "TEST-DEMO", "status": "CLOSED", "net_pnl": "39.95"},
        {"symbol": "DEMO-TRADE", "status": "OPEN", "net_pnl": None},
    ]
    result = summarize_trades(trades)
    assert Decimal(result["net_pnl"]) == Decimal("12.50")
    assert Decimal(result["balance"]) == Decimal(os.environ["PAPER_STARTING_CAPITAL"]) + Decimal("12.50")
    assert result["total_trades"] == 1
    assert result["closed_trades"] == 1
    assert result["open_trades"] == 0
    assert result["excluded_test_demo_trades"] == 2
    assert result["audit_trade_count"] == 3


def test_missing_capital_does_not_invent_a_paper_balance(monkeypatch):
    monkeypatch.delenv("PAPER_STARTING_CAPITAL", raising=False)
    result = summarize_trades([])
    assert result["starting_capital"] is None
    assert result["balance"] is None
    assert result["capital_configured"] is False


def test_paper_performance_reads_capital_from_environment(monkeypatch):
    monkeypatch.setenv("PAPER_STARTING_CAPITAL", "9876.54")
    result = summarize_trades([])
    assert result["starting_capital"] == "9876.54"
    assert result["balance"] == "9876.54"



def test_paper_account_capital_tracks_env_and_ignores_legacy_db_value(tmp_path, monkeypatch):
    database = tmp_path / "paper-account.db"

    def connect_test_db():
        db = sqlite3.connect(database, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("CREATE TABLE IF NOT EXISTS app_state(key TEXT PRIMARY KEY,value TEXT)")
        db.execute("""CREATE TABLE IF NOT EXISTS positions(
            symbol TEXT,status TEXT,net_pnl TEXT,costs_json TEXT,opened_at TEXT
        )""")
        return db

    monkeypatch.setattr(performance, "connect", connect_test_db)
    monkeypatch.setenv("PAPER_STARTING_CAPITAL", "5000")

    first = performance.paper_performance()
    assert first["starting_capital"] == "5000"
    assert first["balance"] == "5000"

    # A legacy persisted baseline must not override the current .env setting.
    monkeypatch.setenv("PAPER_STARTING_CAPITAL", "9000")
    with connect_test_db() as db:
        db.execute(
            "INSERT INTO app_state(key,value) VALUES('paper_account_starting_capital','5000')"
        )
        db.execute(
            "INSERT INTO positions(symbol,status,net_pnl,costs_json,opened_at) "
            "VALUES('RELIANCE','CLOSED','125.50','{}','2026-12-09T10:00:00Z')"
        )

    after_restart = performance.paper_performance()
    assert after_restart["starting_capital"] == "9000"
    assert after_restart["net_pnl"] == "125.50"
    assert after_restart["balance"] == "9125.50"
