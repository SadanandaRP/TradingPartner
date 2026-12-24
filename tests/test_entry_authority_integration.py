import pytest
from types import SimpleNamespace
import core.database as database
from core.database import initialize_database
from services.paper_broker import open_position
from recovery.kill_switch import activate

@pytest.fixture
def isolated_db(tmp_path, monkeypatch):
    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / "paper.db")))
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
    import services.quote_snapshot_store as quote_store
    import services.scanner as scanner
    import time
    def fresh_marks(symbols, max_age_seconds=15):
        now = time.time()
        return {
            symbol: {
                "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
                "bid": "99.95", "ask": "100.00", "ltp": "99.98", "volume": 10000,
                "last_trade_timestamp": int(now), "received_at": now,
            }
            for symbol in symbols
        }
    monkeypatch.setattr(quote_store, "read_quotes", fresh_marks)
    monkeypatch.setattr(guardian_worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})
    monkeypatch.setattr(risk, "daily_paper_stats", lambda now=None: {
        "weekly_available": True, "weekly_halted": False,
        "journal_available": True, "realized_net_pnl": 0,
        "unrealized_net_pnl": 0, "losing_trades": 0,
        "consecutive_losses": 0, "weekly_loss_pct": 0,
    })

def test_paper_broker_rechecks_entry_cutoff_inside_commit(isolated_db, tmp_path, monkeypatch):
    import time
    import services.clock_health as clock_health
    import services.market_session as market_session
    import services.rolling_indicators as rolling
    import services.portfolio_observations as observations
    import services.quote_snapshot_store as quote_store
    import services.scanner as scanner
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    now = time.time()
    symbol = "NSE:RELIANCE-EQ"
    quote = {
        "symbol": "RELIANCE", "source": "FYERS_DATA_SOCKET", "fyers_symbol": symbol,
        "bid": "100", "ask": "100.05", "ltp": "100.02", "volume": 1000,
        "timestamp": int(now), "last_trade_timestamp": int(now),
        "response_received_at": now, "received_at": now,
    }
    depth = {
        "valid": True, "source": "FYERS_DEPTH_SOCKET", "fyers_symbol": symbol,
        "bid": "100", "ask": "100.05", "received_at": now,
        "bids": [{"price": "100", "size": 100}],
        "asks": [{"price": "100.05", "size": 100}],
    }
    monkeypatch.setattr(quote_store, "read_quotes",
        lambda requested, max_age_seconds=15: {symbol: quote})
    monkeypatch.setattr(quote_store, "read_depths",
        lambda requested, max_age_seconds=15: {symbol: depth})
    master_path = tmp_path / "daily-master.json"
    master_path.write_text("unchanged", encoding="utf-8")
    monkeypatch.setattr(scanner, "load_instrument_tick_sizes", lambda **kwargs: {
        "valid": True, "path": str(master_path),
        "tick_sizes": {"RELIANCE": "0.05"},
        "security_controls": {"RELIANCE": {
            "trade_status": 1, "series": "EQ", "surveillance_status": "",
            "upper_price": "110", "lower_price": "90",
            "master_session_date": "2026-12-07",
        }},
        "security_controls_missing": [], "session_date": "2026-12-07",
    })
    active_bar = {
        "volume": "1000", "feed_generation": 1,
        "latest_completed_timestamp": 1765100400,
    }
    monkeypatch.setattr(observations, "current_5m_bar_observation",
        lambda requested: active_bar)
    monkeypatch.setattr(rolling, "get_indicator_snapshot", lambda requested: {
        "status": "READY", "indicator_source": "CANDLE_STORE_COMPLETED_CANDLES",
        "atr14": "1.0", "feed_generation": 1,
        "latest_5m_timestamp": active_bar["latest_completed_timestamp"],
    })
    states = iter([
        {"calendar_verified": True, "is_trading_day": True, "market_open": True,
         "entry_window_allowed_by_clock": True, "session_date": "2026-12-07"},
        {"calendar_verified": True, "is_trading_day": True, "market_open": True,
         "entry_window_allowed_by_clock": False, "session_date": "2026-12-07"},
    ])
    monkeypatch.setattr(market_session, "market_session_status",
        lambda **kwargs: next(states))
    with pytest.raises(ValueError, match="FINAL_NSE_ENTRY_WINDOW_CLOSED_OR_UNVERIFIED"):
        open_position(symbol, "LONG", 1, "100", "100.05",
            "98.60", "104", strategy_managed=False, quote_snapshot=quote,
            require_market_session=True, tick_size="0.05",
            session_key="paper_entry:2026-12-07:RELIANCE")


def test_paper_broker_enforces_hierarchical_kill_switch(isolated_db):
    from core.database import connect
    with connect() as db:
        activate(db, level="STRATEGY", actor="test", reason="test freeze")
    with pytest.raises(ValueError, match="HIERARCHICAL_KILL_SWITCH"):
        open_position("NSE:TEST", "LONG", 1, "99", "100", "95", "115", tick_size="0.05")

def test_paper_broker_rejects_crossed_or_nonfinite_quotes(isolated_db):
    with pytest.raises(ValueError, match="Crossed quote"):
        open_position("NSE:TEST", "LONG", 1, "101", "100", "95", "110")
    with pytest.raises(ValueError, match="finite"):
        open_position("NSE:TEST", "LONG", 1, "99", "NaN", "95", "110")

def test_paper_broker_enforces_duplicate_symbol_inside_transaction(isolated_db):
    open_position("NSE:RELIANCE-EQ", "LONG", 100, "99", "100", "95", "125", tick_size="0.05")
    with pytest.raises(ValueError, match="SYMBOL_ALREADY_HAS_OPEN_POSITION"):
        open_position("NSE:RELIANCE-EQ", "LONG", 100, "99", "100", "95", "125", tick_size="0.05")

def test_legacy_dashboard_kill_switch_is_seen_by_central_authority(isolated_db):
    from core.database import connect
    from recovery.kill_switch import entries_blocked
    with connect() as db:
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('kill_switch','ON')")
        assert entries_blocked(db) is True

def test_operator_recovery_clears_legacy_and_hierarchical_switches_atomically(isolated_db):
    from core.database import connect
    from recovery.kill_switch import activate,entries_blocked,recovery_authorized
    with connect() as db:
        activate(db,level="ACCOUNT_FREEZE",actor="test",reason="freeze")
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('kill_switch','ON')")
        assert entries_blocked(db) is True
        assert recovery_authorized(db,actor="operator",reconciliation_complete=True,
            integrity_valid=True,explicit_authorization=True) is True
        assert entries_blocked(db) is False

def test_operator_recovery_clears_legacy_only_freeze(isolated_db):
    from core.database import connect
    from recovery.kill_switch import entries_blocked,recovery_authorized
    with connect() as db:
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('kill_switch','ON')")
        assert entries_blocked(db) is True
        assert recovery_authorized(db,actor="operator",reconciliation_complete=True,
            integrity_valid=True,explicit_authorization=True) is True
        assert entries_blocked(db) is False
        assert db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()["value"]=="OFF"


def test_paper_broker_enforces_two_open_position_slot_limit(isolated_db):
    open_position("NSE:AAA-EQ", "LONG", 100, "99", "100", "95", "125", tick_size="0.05")
    open_position("NSE:BBB-EQ", "LONG", 100, "99", "100", "95", "125", tick_size="0.05")
    with pytest.raises(ValueError, match="max two open slots"):
        open_position("NSE:CCC-EQ", "LONG", 100, "99", "100", "95", "125", tick_size="0.05")
    from services.paper_broker import positions
    assert sum(p["status"] == "OPEN" for p in positions()) == 2


def test_paper_broker_refuses_live_mode_configuration(isolated_db, monkeypatch):
    from types import SimpleNamespace
    import services.paper_broker as broker

    monkeypatch.setattr(
        broker, "settings",
        SimpleNamespace(paper_only=False, live_orders_enabled=True),
    )
    with pytest.raises(RuntimeError, match="outside PAPER_ONLY mode"):
        open_position("NSE:AAA-EQ", "LONG", 1, "99", "100", "95", "110")
