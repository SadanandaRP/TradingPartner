"""Paper-trading readiness acceptance tests.

These tests use isolated SQLite databases and mocked provider boundaries. They
must never submit broker orders or depend on live FYERS credentials.
Run with: python -m pytest -q
"""
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

import core.database as database
from core.database import initialize_database


@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "paper-readiness.db")),
    )
    initialize_database()
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import json
    week = datetime.now(ZoneInfo("Asia/Kolkata")).date().isocalendar()
    weekly_state = {
        "week_key": f"{week.year}-W{week.week:02d}",
        "starting_equity": "100000", "loss_pct": "0", "halted": False,
    }
    with database.connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
            ("paper_weekly_risk_state", json.dumps(weekly_state)),
        )
        db.execute(
            "INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
            ("paper_account_starting_capital", "100000"),
        )
    import services.risk as risk
    import services.paper_guardian_worker as guardian_worker
    monkeypatch.setattr(guardian_worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})
    monkeypatch.setattr(risk, "daily_paper_stats", lambda now=None: {
        "weekly_available": True, "weekly_halted": False,
        "journal_available": True, "realized_net_pnl": 0,
        "unrealized_net_pnl": 0, "losing_trades": 0,
        "consecutive_losses": 0, "weekly_loss_pct": 0,
        "peak_drawdown_active": False, "peak_equity": "100000",
    })


def _fresh_quote_values(now_epoch):
    return {
        "bid": "100.00",
        "ask": "100.05",
        "ltp": "100.02",
        "volume": 10000,
        "timestamp": now_epoch,
        "received_at": now_epoch,
    }


# 1. Full suite / scanner-to-paper-entry safety boundary ---------------------

def test_paper_run_never_enters_when_scanner_is_not_research_ready(
    isolated_db, monkeypatch
):
    import routers.strategy as strategy

    monkeypatch.setattr(
        strategy, "scan",
        lambda symbols: {
            "status": "BLOCKED",
            "reason": "MARKET_CONTEXT_UNAVAILABLE",
            "entry_authorized": False,
            "signals": [],
        },
    )
    result = strategy.run_paper_strategy("RELIANCE")
    assert result["status"] == "NO_ENTRIES"
    assert result["opened"] == []
    assert result["reason"] == "SCANNER_NOT_RESEARCH_READY"


def test_paper_run_never_enters_when_scanner_has_no_signals(
    isolated_db, monkeypatch
):
    import routers.strategy as strategy

    monkeypatch.setattr(
        strategy, "scan",
        lambda symbols: {
            "status": "RESEARCH_ONLY",
            "signals": [],
            "entry_authorized": False,
        },
    )
    result = strategy.run_paper_strategy("RELIANCE")
    assert result["status"] == "NO_ENTRIES"
    assert result["opened"] == []
    assert result["reason"] == "SCAN_VALIDATION_NOT_PASSED"


def test_paper_broker_rejects_strategy_entry_without_required_session_context(
    isolated_db
):
    from services.paper_broker import open_position

    with pytest.raises(ValueError, match="STRATEGY_MANAGED_ENTRY_REQUIRES_SESSION_AND_FINAL_MARKET_VALIDATION"):
        open_position(
            "NSE:RELIANCE-EQ", "LONG", 1, "100", "100.05", "98", "104",
            strategy_managed=True, require_market_session=True, tick_size="0.05",
        )


# 2. Quote freshness, data failures, API interruptions and recovery ---------

def test_quote_validation_accepts_fresh_two_sided_market():
    from services.market_data import validate_quote

    now = 1_800_000_000.0
    result = validate_quote(**_fresh_quote_values(now), now=now)
    assert result["quote_valid"] is True
    assert result["entry_eligible"] is True


def test_quote_validation_blocks_stale_market_data():
    from services.market_data import validate_quote

    now = 1_800_000_000.0
    values = _fresh_quote_values(now - 30)
    result = validate_quote(**values, now=now, max_age_seconds=15)
    assert result["quote_valid"] is False
    assert "STALE_QUOTE" in result["quality_reasons"]


def test_quote_validation_blocks_future_timestamp():
    from services.market_data import validate_quote

    now = 1_800_000_000.0
    values = _fresh_quote_values(now + 2)
    result = validate_quote(**values, now=now)
    assert result["quote_valid"] is False
    assert "FUTURE_LAST_TRADE_TIMESTAMP" in result["quality_reasons"]


def test_market_data_fails_closed_when_fyers_disconnected(monkeypatch):
    import services.market_data as market_data

    monkeypatch.setattr(
        market_data, "run_fyers_rest_call",
        lambda *args, **kwargs: (_ for _ in ()).throw(ConnectionError("disconnected")),
    )
    with pytest.raises(market_data.MarketDataUnavailable, match="FYERS quote request failed"):
        market_data.fetch_live_quotes(["RELIANCE"])


def test_market_data_translates_provider_exception_to_unavailable(monkeypatch):
    import services.market_data as market_data

    class BrokenFyers:
        def quotes(self, payload):
            raise TimeoutError("simulated provider timeout")

    fake_client = BrokenFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    with pytest.raises(market_data.MarketDataUnavailable, match="request failed"):
        market_data.fetch_live_quotes(["RELIANCE"])


# 3. Stop-loss, profit-lock and monitoring calculations ---------------------

@pytest.mark.parametrize(
    "side,entry,mark,expected_positive",
    [
        ("LONG", "100", "103", True),
        ("SHORT", "100", "97", True),
        ("LONG", "100", "99", False),
        ("SHORT", "100", "101", False),
    ],
)
def test_net_peak_r_calculation_respects_trade_direction(
    side, entry, mark, expected_positive
):
    from services.paper_guardian import executable_net_peak_r

    peak_r, friction = executable_net_peak_r(
        side, entry, mark, "2", 10
    )
    assert (peak_r > 0) is expected_positive
    assert friction > Decimal("0")


def test_costs_reduce_profit_lock_peak_r():
    from services.paper_guardian import executable_net_peak_r

    net_peak, friction = executable_net_peak_r(
        "LONG", "100", "104", "2", 10
    )
    gross_peak = Decimal("2")
    assert friction > 0
    assert net_peak < gross_peak


def test_profit_lock_stop_is_not_loosened_by_tick_rounding():
    from services.paper_guardian import round_protective_stop

    long_stop = round_protective_stop("101.037", "0.05", "LONG")
    short_stop = round_protective_stop("98.963", "0.05", "SHORT")
    assert long_stop == Decimal("101.00")
    assert short_stop == Decimal("99.00")


# 4. Paper-entry risk and execution safety ----------------------------------

def test_paper_broker_rejects_crossed_quotes(isolated_db):
    from services.paper_broker import open_position

    with pytest.raises(ValueError, match="Crossed quote"):
        open_position(
            "NSE:RELIANCE-EQ", "LONG", 1, "100.10", "100.00", "98", "104"
        )


def test_paper_broker_rejects_unaligned_tick_prices(isolated_db):
    from services.paper_broker import open_position

    with pytest.raises(ValueError, match="tick size"):
        open_position(
            "NSE:RELIANCE-EQ", "LONG", 1, "100.00", "100.05",
            "98.01", "104.00", tick_size="0.05",
        )


def test_paper_broker_final_gate_includes_unrealized_daily_loss(isolated_db, monkeypatch):
    import time
    from services.paper_broker import open_position
    from core.database import connect
    import services.quote_snapshot_store as quote_store

    now = time.time()
    symbol = "NSE:LOSS-EQ"
    with connect() as db:
        db.execute("""INSERT INTO positions(
            position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,
            opened_at,initial_stop_loss,mis_leverage_factor,strategy_managed
        ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",(
            "PAPER-UNREALIZED-LOSS",symbol,"LONG",700,"100","95","120","OPEN",
            datetime.now(timezone.utc).isoformat(),"95","4.00",0,
        ))
    quote = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
        "bid": "90", "ask": "91", "ltp": "90.5", "volume": 10000,
        "last_trade_timestamp": int(now), "received_at": now,
    }
    monkeypatch.setattr(quote_store, "read_quotes",
        lambda symbols, max_age_seconds=15: {symbol: quote})
    with pytest.raises(ValueError, match="DAILY_LOSS_LIMIT_REACHED"):
        open_position("NSE:RELIANCE-EQ", "LONG", 100, "100", "100.05", "98", "125", tick_size="0.05")


def test_paper_broker_enforces_phase_one_slot_limit(isolated_db, monkeypatch):
    import time
    from services.paper_broker import open_position
    import services.quote_snapshot_store as quote_store

    def fresh_marks(symbols, max_age_seconds=15):
        now = time.time()
        return {symbol: {
            "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
            "bid": "100", "ask": "100.05", "ltp": "100.02", "volume": 10000,
            "last_trade_timestamp": int(now), "received_at": now,
        } for symbol in symbols}
    monkeypatch.setattr(quote_store, "read_quotes", fresh_marks)
    open_position("NSE:AAA-EQ", "LONG", 100, "100", "100.05", "95", "125", tick_size="0.05")
    open_position("NSE:BBB-EQ", "LONG", 100, "100", "100.05", "95", "125", tick_size="0.05")
    with pytest.raises(ValueError, match="max two open slots"):
        open_position("NSE:CCC-EQ", "LONG", 100, "100", "100.05", "95", "125", tick_size="0.05")


# 5. Actual paper result accounting -----------------------------------------

def test_paper_results_exclude_test_demo_trades_and_use_net_pnl():
    from services.paper_performance import summarize_trades

    result = summarize_trades([
        {"symbol": "NSE:AAA", "status": "CLOSED", "net_pnl": "120",
         "strategy_managed": True, "module_scores": {"trend": 20}},
        {"symbol": "NSE:BBB", "status": "CLOSED", "net_pnl": "-45",
         "strategy_managed": True, "module_scores": {"trend": 18}},
        {"symbol": "TEST-SYMBOL", "status": "CLOSED", "net_pnl": "9999"},
        {"symbol": "NSE:CCC", "status": "OPEN", "net_pnl": "0"},
    ])
    assert result["closed_trades"] == 2
    assert result["winning_trades"] == 1
    assert result["losing_trades"] == 1
    assert Decimal(result["net_pnl"]) == Decimal("75")
    assert result["excluded_test_demo_trades"] == 1
    assert result["account_type"] == "PAPER"


def test_strategy_analytics_require_strategy_evidence():
    from services.paper_performance import is_strategy_analytics_trade

    assert is_strategy_analytics_trade({
        "symbol": "NSE:AAA", "strategy_managed": True,
        "module_scores": {"trend": 20},
    })
    assert not is_strategy_analytics_trade({
        "symbol": "NSE:BBB", "strategy_managed": False,
        "module_scores": {"trend": 20},
    })
    assert not is_strategy_analytics_trade({
        "symbol": "TEST-AAA", "strategy_managed": True,
        "module_scores": {"trend": 20},
    })


def test_legacy_position_margin_migration_defaults_to_cash_funded(isolated_db):
    with database.connect() as db:
        columns = {row["name"]: row for row in db.execute("PRAGMA table_info(positions)")}
    assert "mis_leverage_factor" in columns
    assert str(columns["mis_leverage_factor"]["dflt_value"]).strip("'") == "1.00"
