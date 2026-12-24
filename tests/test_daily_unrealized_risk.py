from datetime import datetime
from zoneinfo import ZoneInfo

import services.risk as risk


IST = ZoneInfo("Asia/Kolkata")


class _Rows:
    def __init__(self, rows):
        self.rows = rows

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0] if self.rows else None


class _DB:
    def __init__(self, open_rows):
        self.open_rows = open_rows

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, *args):
        if "status='CLOSED'" in query:
            return _Rows([])
        return _Rows(self.open_rows)


def _open_position():
    return {
        "symbol": "NSE:TCS-EQ", "side": "LONG", "quantity": 10,
        "entry_price": "100", "opened_at": "2026-12-08T04:00:00+00:00",
    }


def test_daily_paper_stats_includes_open_position_unrealized_loss(monkeypatch):
    import time
    import services.market_data as market_data
    from services import quote_snapshot_store

    monkeypatch.setattr(risk, "connect", lambda: _DB([_open_position()]))
    monkeypatch.setattr(risk, "consecutive_paper_loss_count", lambda db: 0)
    monkeypatch.setattr(risk, "update_peak_equity_drawdown_state", lambda *args, **kwargs: {
        "peak_equity": "100000", "drawdown_pct": "0", "limit_pct": "10",
        "threshold_active": False,
    })
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {
        "NSE:TCS-EQ": {
            "bid": "90", "ask": "90.1", "ltp": "90", "volume": 10000,
            "last_trade_timestamp": time.time(), "received_at": time.time(),
            "source": "FYERS_DATA_SOCKET",
        }
    })
    monkeypatch.setattr(market_data, "canonical_symbol", lambda symbol: symbol)
    monkeypatch.setattr(market_data, "validate_quote", lambda **kwargs: {
        "quote_valid": True, "quote_fresh": True,
    })
    monkeypatch.setattr(risk, "paper_performance", lambda: {
        "capital_configured": True, "balance": 100000,
    })
    monkeypatch.setattr(risk, "_persist_weekly_risk_state", lambda *args: {
        "weekly_available": True, "weekly_halted": False,
        "weekly_warning": False, "weekly_loss_pct": 0,
    })

    result = risk.daily_paper_stats(
        datetime(2026, 12, 8, 10, 0, tzinfo=IST)
    )

    assert result["journal_available"] is True
    assert result["mark_available"] is True
    assert result["realized_net_pnl"] == 0
    assert result["unrealized_net_pnl"] < 0
    assert result["session_net_pnl"] < 0


def test_daily_paper_stats_fails_closed_when_open_position_mark_is_missing(monkeypatch):
    from services import quote_snapshot_store

    monkeypatch.setattr(risk, "connect", lambda: _DB([_open_position()]))
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: {})

    result = risk.daily_paper_stats(
        datetime(2026, 12, 8, 10, 0, tzinfo=IST)
    )

    assert result["journal_available"] is False
    assert result["mark_available"] is False



def test_daily_risk_ignores_test_and_demo_positions(monkeypatch):
    closed = [
        {"symbol": "TEST-LOSS", "net_pnl": "-9000", "closed_at": "2026-12-08T04:00:00+00:00"},
        {"symbol": "DEMO_GAIN", "net_pnl": "12000", "closed_at": "2026-12-08T04:30:00+00:00"},
    ]
    opened = [{
        "symbol": "TEST-EQ", "side": "LONG", "quantity": 10,
        "entry_price": "100", "opened_at": "2026-12-08T04:00:00+00:00",
    }]
    class _RiskDB:
        def __enter__(self): return self
        def __exit__(self, *args): return False
        def execute(self, query, *args):
            if "status='CLOSED'" in query and "AND symbol NOT LIKE" in query:
                return _Rows([])
            if "status='CLOSED'" in query: return _Rows(closed)
            if "status='OPEN'" in query: return _Rows(opened)
            return _Rows([{"n": 0}])
    monkeypatch.setattr(risk, "connect", lambda: _RiskDB())
    from services import quote_snapshot_store
    requested_symbols = []
    monkeypatch.setattr(risk, "consecutive_paper_loss_count", lambda db: 0)
    monkeypatch.setattr(risk, "update_peak_equity_drawdown_state", lambda *args, **kwargs: {
        "peak_equity": "100000", "drawdown_pct": "0", "limit_pct": "10",
        "threshold_active": False,
    })
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda symbols, max_age_seconds=15: requested_symbols.extend(symbols) or {})
    monkeypatch.setattr(risk, "paper_performance", lambda: {
        "capital_configured": True, "balance": 100000,
    })
    monkeypatch.setattr(risk, "_persist_weekly_risk_state", lambda *args: {
        "weekly_available": True, "weekly_halted": False,
        "weekly_warning": False, "weekly_loss_pct": 0,
    })
    result = risk.daily_paper_stats(datetime(2026, 12, 8, 10, 0, tzinfo=IST))
    assert result["closed_trades"] == 0
    assert result["losing_trades"] == 0
    assert result["realized_net_pnl"] == 0
    assert result["unrealized_net_pnl"] == 0
    assert result["journal_available"] is True
    assert requested_symbols == []


def test_assess_new_entry_blocks_when_realized_plus_unrealized_loss_hits_daily_cap(monkeypatch):
    class _StateDB:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, query, *args):
            return type("_Row", (), {"fetchone": lambda self: None})()

    monkeypatch.setattr(risk, "connect", lambda: _StateDB())
    monkeypatch.setattr(risk, "entries_blocked", lambda db: False)
    monkeypatch.setattr(risk, "daily_paper_stats", lambda now=None: {
        "closed_trades": 0, "losing_trades": 0,
        "realized_net_pnl": 0, "unrealized_net_pnl": -6000,
        "journal_available": True, "mark_available": True,
        "consecutive_losses": 0, "weekly_available": True,
        "weekly_halted": False, "weekly_loss_pct": 0,
        "peak_drawdown_active": False,
    })

    result = risk.assess_new_entry(
        1, "100", "99.5", [], equity="100000",
        target_price="102", side="LONG",
    )

    assert result["approved"] is False
    assert "DAILY_LOSS_LIMIT" in result["reasons"]
