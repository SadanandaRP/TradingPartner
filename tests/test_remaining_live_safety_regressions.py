"""Additional regression tests for the live-data, session and paper-safety boundaries.

All provider calls are mocked. These tests do not authenticate with FYERS or place
broker orders; they verify local fail-closed behaviour only.
"""
from __future__ import annotations

import json
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from services import fyers_data_socket as stream


@pytest.fixture(autouse=True)
def _guardian_ready(monkeypatch):
    import services.paper_guardian_worker as worker
    monkeypatch.setattr(worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})
from services import market_data

IST = ZoneInfo("Asia/Kolkata")


@pytest.fixture(autouse=True)
def isolated_socket_state(monkeypatch):
    stream._recovery_cancel.clear()
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
        stream._state.update(
            status="CONNECTED", connected=True, recovery_required=False,
            reconnect_gap_detected=False, last_error=None, messages_received=0,
            symbols_seen=0,
        )
    yield
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
        stream._state.update(
            status="STOPPED", connected=False, recovery_required=False,
            reconnect_gap_detected=False, last_error=None, messages_received=0,
            symbols_seen=0,
        )
    stream._recovery_cancel.clear()


def _tick(symbol, stamp, *, ltp=100.0, volume=1000, last_qty=0):
    return {
        "type": "sf", "symbol": symbol, "ltp": ltp,
        "last_traded_time": stamp, "exch_feed_time": stamp,
        "vol_traded_today": volume, "last_traded_qty": last_qty,
        "bid_price": ltp - 0.05, "ask_price": ltp + 0.05,
        "open_price": ltp, "high_price": ltp, "low_price": ltp,
        "prev_close_price": ltp - 1,
    }


def test_socket_rejects_unknown_malformed_and_out_of_order_ticks(monkeypatch):
    moment = datetime(2026, 12, 7, 10, 0, tzinfo=IST).timestamp()
    monkeypatch.setattr(stream.time, "time", lambda: moment)

    assert stream.handle_message(_tick("NSE:NOT-IN-UNIVERSE-EQ", moment)) is False
    assert stream.handle_message({"type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 0,
                                  "last_traded_time": moment}) is False

    symbol = "NSE:RELIANCE-EQ"
    assert stream.handle_message(_tick(symbol, moment, ltp=100)) is True
    assert stream.handle_message(_tick(symbol, moment - 1, ltp=99)) is False
    quote = stream.quote_snapshot(symbol)
    assert quote["ltp"] == 100
    assert stream.snapshot()["messages_received"] == 1


def test_socket_quote_visibility_is_separate_from_recovery_readiness(monkeypatch):
    from services.research_scanner_worker import _data_quality_readiness

    moment = datetime(2026, 12, 7, 10, 0, tzinfo=IST).timestamp()
    monkeypatch.setattr(stream.time, "time", lambda: moment)
    symbol = "NSE:RELIANCE-EQ"
    assert stream.handle_message(_tick(symbol, moment))
    assert stream.quote_snapshot(symbol) is not None

    stream._state.update(connected=False, status="DISCONNECTED")
    assert stream.quote_snapshot(symbol) is None
    stream._state.update(connected=True, status="CONNECTED", recovery_required=True)
    # A fresh quote remains observable for diagnostics while the transport is
    # recovering; the global readiness gate must still pause scanner activity.
    assert stream.quote_snapshot(symbol) is not None
    assert stream.snapshot()["recovery_required"] is True
    readiness = _data_quality_readiness({
        "status": "DEGRADED", "scanner_feed_status": "DEGRADED",
    })
    assert readiness["status"] == "WAITING_FOR_DATA_QUALITY"
    assert readiness["entry_authorized"] is False
    assert readiness["live_orders_enabled"] is False
def test_socket_rejects_stale_quote_snapshot(monkeypatch):
    moment = datetime(2026, 12, 7, 10, 0, tzinfo=IST).timestamp()
    clock = {"now": moment}
    monkeypatch.setattr(stream.time, "time", lambda: clock["now"])
    symbol = "NSE:RELIANCE-EQ"
    assert stream.handle_message(_tick(symbol, moment))
    clock["now"] += 16
    assert stream.quote_snapshot(symbol, max_age_seconds=15) is None


def test_local_candles_aggregate_ohlcv_without_inventing_initial_volume(monkeypatch):
    first = datetime(2026, 12, 7, 10, 0, 1, tzinfo=IST).timestamp()
    clock = {"now": first}
    monkeypatch.setattr(stream.time, "time", lambda: clock["now"])
    symbol = "NSE:RELIANCE-EQ"

    observations = [
        (100, 1000, None),
        (101, 1020, 20),
        (103, 1040, 20),
        (102, 1060, 20),
        (104, 1080, 20),
        (105, 1100, 20),
    ]
    for index, (ltp, cumulative, last_qty) in enumerate(observations):
        stamp = first + index * 60
        clock["now"] = stamp
        assert stream.handle_message(_tick(
            symbol, stamp, ltp=ltp, volume=cumulative, last_qty=last_qty,
        ))

    # Five completed 1m sources now exist; the sixth minute is only forming.
    clock["now"] = first + 300
    stream._rebuild_derived_candles(symbol)
    one = stream.candle_snapshot(symbol, 1, completed_only=False)
    five = stream.candle_snapshot(symbol, 5, completed_only=True)
    fifteen = stream.candle_snapshot(symbol, 15, completed_only=False)

    assert len(one) == 6
    assert one[0]["volume"] == 0  # no baseline or last-trade quantity on first tick
    assert [row["volume"] for row in one[1:5]] == [20, 20, 20, 20]
    assert one[1]["volume_source"] == "FYERS_LAST_TRADE_QTY_VERIFIED"
    assert one[1]["volume_baseline_valid"] is True

    assert len(five) == 1
    assert five[0]["open"] == 100
    assert five[0]["high"] == 104
    assert five[0]["low"] == 100
    assert five[0]["close"] == 104
    assert five[0]["volume"] == 80
    # The first cumulative observation occurred after the interval opened.
    # Later exact trade deltas cannot reconstruct the unobserved first minute.
    assert five[0]["volume_baseline_valid"] is False
    assert five[0]["volume_source"] == "DERIVED_FROM_1M_BASELINE_UNVERIFIED"

    assert len(fifteen) == 1
    assert fifteen[0]["close"] == 104
    assert fifteen[0]["volume"] == 80
    assert fifteen[0]["volume_baseline_valid"] is False
    assert fifteen[0]["volume_source"] == "DERIVED_FROM_5M_BASELINE_UNVERIFIED"


def test_candle_inspection_endpoint_rejects_unsupported_resolution():
    from fastapi import HTTPException
    from services.fyers_connection import fyers_data_socket_candles

    with pytest.raises(HTTPException, match="resolution must be 1, 5 or 15"):
        fyers_data_socket_candles(symbol="RELIANCE", resolution=3, limit=20)


def test_websocket_quote_depth_composite_satisfies_final_fyers_snapshot_contract():
    now = datetime.now(IST).timestamp()
    symbol = "NSE:RELIANCE-EQ"
    streamed_quote = {
        "symbol": "RELIANCE",
        "fyers_symbol": symbol,
        "bid": 100,
        "ask": 100.01,
        "ltp": 100.005,
        "volume": 1000,
        "timestamp": now,
        "snapshot_received_at": now,
        "source": "FYERS_DATA_SOCKET",
    }
    depth = {
        "fyers_symbol": symbol,
        "bid": "100",
        "ask": "100.01",
        "ltp": "100.005",
        "volume": 1000,
        "last_trade_timestamp": now,
        "last_trade_fresh": True,
        "snapshot_received_at": now,
        "depth_valid": True,
        "bid_depth_qty": 500,
        "ask_depth_qty": 500,
        "bid_top_qty": 200,
        "ask_top_qty": 200,
        "bid_levels": [{"price": "100", "volume": 200}],
        "ask_levels": [{"price": "100.01", "volume": 200}],
    }

    attached = market_data.attach_market_depth(streamed_quote, depth)

    assert attached["source"] == "FYERS"
    assert attached["quote_source"] == "FYERS_DATA_SOCKET"
    assert attached["depth_source"] == "FYERS_DEPTH"
    assert attached["response_received_at"] == now
    final_check = market_data.validate_quote(
        bid=attached["bid"],
        ask=attached["ask"],
        ltp=attached["ltp"],
        volume=attached["volume"],
        timestamp=attached["timestamp"],
        received_at=attached["response_received_at"],
        now=now,
        max_age_seconds=15,
    )
    assert final_check["entry_eligible"] is True


def test_quote_quality_treats_observed_spread_as_cost_not_hard_entry_gate():
    now = datetime(2026, 12, 7, 10, 0, tzinfo=IST).timestamp()
    result = market_data.validate_quote(
        bid=100, ask=100.20, ltp=100.10, volume=1000,
        timestamp=now, received_at=now, now=now,
    )
    assert result["quote_valid"] is True
    assert result["entry_eligible"] is True
    assert result["spread_pct"] > 0
    assert "SPREAD_ABOVE_ENTRY_LIMIT" not in result["entry_rejection_reasons"]


def test_quote_quality_rejects_future_trade_and_snapshot_timestamps():
    now = datetime(2026, 12, 7, 10, 0, tzinfo=IST).timestamp()
    result = market_data.validate_quote(
        bid=100, ask=100.01, ltp=100.005, volume=1000,
        timestamp=now + 1, received_at=now + 1, now=now,
    )
    assert result["quote_valid"] is False
    assert "FUTURE_LAST_TRADE_TIMESTAMP" in result["quality_reasons"]
    assert "FUTURE_SNAPSHOT_TIME" in result["quality_reasons"]


def test_exchange_calendar_rejects_invalid_schema(tmp_path, monkeypatch):
    path = tmp_path / "holidays.json"
    path.write_text(json.dumps({"exchange": "BSE", "holidays": []}), encoding="utf-8")
    monkeypatch.setenv("NSE_HOLIDAYS_FILE", str(path))
    from services.exchange_calendar import load_nse_holidays
    result = load_nse_holidays()
    assert result["available"] is False
    assert result["reason"] == "NSE_HOLIDAY_FILE_INVALID"


def test_previous_nse_session_skips_weekends_and_exchange_holidays():
    from datetime import date
    from services.exchange_calendar import previous_nse_session
    # Tuesday after Monday holiday; weekend is skipped as well.
    assert previous_nse_session(date(2026, 12, 8), {"2026-12-07"}) == date(2026, 12, 4)


def test_exchange_calendar_rejects_datetime_where_date_is_required():
    from services.exchange_calendar import is_nse_trading_day
    with pytest.raises(ValueError, match="date without a time"):
        is_nse_trading_day(datetime(2026, 12, 7, 10, 0))


def test_kill_switch_cannot_be_recovered_without_all_operator_gates():
    import sqlite3
    from recovery.kill_switch import activate, entries_blocked, initialize, recovery_authorized
    db = sqlite3.connect(":memory:")
    db.row_factory = __import__("sqlite3").Row
    initialize(db)
    activate(db, level="ACCOUNT_FREEZE", actor="test", reason="test freeze")
    assert entries_blocked(db) is True
    assert recovery_authorized(
        db, actor="operator", reconciliation_complete=True,
        integrity_valid=True, explicit_authorization=False,
    ) is False
    assert entries_blocked(db) is True
    assert recovery_authorized(
        db, actor="operator", reconciliation_complete=False,
        integrity_valid=True, explicit_authorization=True,
    ) is False
    assert entries_blocked(db) is True
    db.close()


def test_kill_switch_rejects_blank_actor_or_reason():
    import sqlite3
    from recovery.kill_switch import activate, initialize
    db = sqlite3.connect(":memory:")
    initialize(db)
    with pytest.raises(ValueError, match="Valid level, actor and reason"):
        activate(db, level="ACCOUNT_FREEZE", actor=" ", reason="freeze")
    with pytest.raises(ValueError, match="Valid level, actor and reason"):
        activate(db, level="ACCOUNT_FREEZE", actor="operator", reason=" ")
    db.close()


def test_paper_broker_requires_final_fyers_snapshot_when_session_gate_enabled(
    tmp_path, monkeypatch
):
    import core.database as database
    from core.database import initialize_database
    from services.paper_broker import open_position

    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "final-gate.db")),
    )
    initialize_database()
    import services.rolling_indicators as rolling
    import services.scanner as scanner
    master_path = tmp_path / "security-master.json"
    master_path.write_text("test master", encoding="utf-8")
    monkeypatch.setattr(scanner, "load_instrument_tick_sizes", lambda **kwargs: {
        "valid": True, "path": str(master_path),
        "tick_sizes": {"RELIANCE": "0.05"},
        "security_controls": {"RELIANCE": {
            "trade_status": 1, "series": "EQ", "surveillance_status": "",
            "upper_price": "110", "lower_price": "90",
        }},
    })
    monkeypatch.setattr(rolling, "get_indicator_snapshot", lambda symbol: {
        "indicator_source": "CANDLE_STORE_COMPLETED_CANDLES", "atr14": "1.0",
    })
    with pytest.raises(ValueError, match="fresh FYERS quote snapshot"):
        open_position(
            "NSE:RELIANCE-EQ", "LONG", 1, "100", "100.05", "98.60", "104",
            require_market_session=True, tick_size="0.05",
        )


def test_paper_broker_rejects_prices_not_aligned_to_instrument_tick(
    tmp_path, monkeypatch
):
    import core.database as database
    from core.database import initialize_database
    from services.paper_broker import open_position

    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "tick-gate.db")),
    )
    initialize_database()
    with pytest.raises(ValueError, match="not aligned to instrument tick size"):
        open_position(
            "NSE:RELIANCE-EQ", "LONG", 1, "100.01", "100.05", "98", "104",
            tick_size="0.05",
        )


def test_paper_broker_enforces_two_open_position_limit(tmp_path, monkeypatch):
    import core.database as database
    from core.database import initialize_database
    from services.paper_broker import open_position

    monkeypatch.setattr(
        database, "settings",
        SimpleNamespace(database_path=str(tmp_path / "slot-limit.db")),
    )
    initialize_database()
    week = datetime.now(IST).date().isocalendar()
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
    monkeypatch.setattr(risk, "daily_paper_stats", lambda now=None: {
        "weekly_available": True, "weekly_halted": False,
        "journal_available": True, "realized_net_pnl": 0,
        "unrealized_net_pnl": 0, "losing_trades": 0,
        "consecutive_losses": 0, "weekly_loss_pct": 0, "peak_drawdown_active": False,
    })
    from decimal import Decimal
    monkeypatch.setattr(risk, "active_position_stop_risk",
        lambda *args, **kwargs: (Decimal("0"), [], []))
    open_position("NSE:RELIANCE-EQ", "LONG", 1, "100", "100.05", "98", "105", tick_size="0.05")
    open_position("NSE:TCS-EQ", "LONG", 1, "200", "200.05", "196", "210", tick_size="0.05")
    with pytest.raises(ValueError, match="max two open slots"):
        open_position("NSE:INFY-EQ", "LONG", 1, "300", "300.05", "294", "315", tick_size="0.05")
