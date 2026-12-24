import pytest
from types import SimpleNamespace
from decimal import Decimal
import core.database as database
from core.database import initialize_database
from monitoring.runtime import current_strategy_health


@pytest.fixture(autouse=True)
def _guardian_ready(monkeypatch):
    import services.paper_guardian_worker as worker
    monkeypatch.setattr(worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})

def test_runtime_degradation_monitor_reads_real_ledger_and_discloses_missing_dimensions(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"health.db")))
    initialize_database()
    result=current_strategy_health()
    assert result["strategy_health"]=="WATCH"
    assert result["closed_strategy_trades"]==0
    assert "No persisted regime attribution" in result["diagnostic_limitations"]

def test_runtime_drawdown_starts_from_account_equity_not_zero(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"drawdown.db")))
    initialize_database()
    from services.paper_broker import open_position,close_position
    position=open_position("NSE:LOSS-EQ","LONG",1,"99","100","95","112",strategy_managed=False,tick_size="0.05")
    exit_snapshot = _mock_verified_exit(monkeypatch, "NSE:LOSS-EQ", "LONG", "90", "91", "90.5")
    close_position(position["position_id"],"90","91","TEST_LOSS",quote_snapshot=exit_snapshot)
    result=current_strategy_health()
    assert result["closed_strategy_trades"]==1
    assert Decimal(result["max_observed_drawdown_pct"])>0
    assert result["strategy_health"]=="WATCH"
    assert result["entries_allowed"] is False



def test_runtime_uses_persisted_paper_account_capital_not_changed_environment(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"persisted-capital.db")))
    initialize_database()
    from services.paper_broker import open_position,close_position
    from core.database import connect

    position=open_position("NSE:BASELINE-EQ","LONG",1,"99","100","95","112",strategy_managed=False,tick_size="0.05")
    exit_snapshot = _mock_verified_exit(monkeypatch, "NSE:BASELINE-EQ", "LONG", "90", "91", "90.5")
    close_position(position["position_id"],"90","91","TEST_LOSS",quote_snapshot=exit_snapshot)
    with connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO app_state(key,value) VALUES('paper_account_starting_capital','200000')"
        )
        pnl=db.execute(
            "SELECT net_pnl FROM positions WHERE position_id=?",(position["position_id"],)
        ).fetchone()["net_pnl"]

    import services.paper_performance as performance
    monkeypatch.setattr(performance,"get_starting_capital",lambda:Decimal("999999"))
    result=current_strategy_health()
    assert result["account_equity_from_starting_capital"] == str(Decimal("200000")+Decimal(str(pnl)))
    assert result["paper_capital_configured"] is True
    assert "No observed execution slippage series" in result["diagnostic_limitations"]
    assert "Signal frequency baseline is not yet persisted" in result["diagnostic_limitations"]


def _mock_verified_exit(monkeypatch, symbol, side, bid, ask, ltp):
    import time
    import services.paper_broker as broker
    import services.quote_snapshot_store as store
    now = time.time()
    quote = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
        "bid": str(bid), "ask": str(ask), "ltp": str(ltp), "volume": 10000,
        "last_trade_timestamp": int(now), "received_at": now,
    }
    depth = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DEPTH_SOCKET",
        "valid": True, "bid": str(bid), "ask": str(ask), "received_at": now,
        "bids": [{"price": str(bid), "size": 100000}],
        "asks": [{"price": str(ask), "size": 100000}],
    }
    monkeypatch.setattr(store, "read_quotes",
        lambda requested, max_age_seconds=15: {symbol: quote})
    monkeypatch.setattr(store, "read_depths",
        lambda requested, max_age_seconds=15: {symbol: depth})
    monkeypatch.setattr(broker, "_validate_exit_snapshot",
        lambda position, bid_d, ask_d, quote_snapshot, **kwargs: {
            "valid": True, "executable_price": str(bid_d if side == "LONG" else ask_d),
        })
    return {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
        "quote_source": "FYERS_QUOTE_SNAPSHOT_STORE",
        "upstream_source": "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT",
        "bid": str(bid), "ask": str(ask), "ltp": str(ltp),
        "l1_bid": str(bid), "l1_ask": str(ask),
        "response_received_at": now, "quote_received_at": now, "received_at": now,
        "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
        "depth_snapshot_received_at": now, "snapshot_received_at": now,
        "bid_levels": [{"price": str(bid), "size": 100000}],
        "ask_levels": [{"price": str(ask), "size": 100000}],
    }
