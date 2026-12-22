import pytest

from routers import api


@pytest.fixture(autouse=True)
def _default_open_nse_session_for_feed_unit_tests(monkeypatch):
    monkeypatch.setattr(api, "_DATA_PREPARATION_CACHE", {"checked_at": 0.0, "payload": None})
    monkeypatch.setattr(api, "_nse_feed_session", lambda now_epoch: {
        "status": "OPEN", "market_open": True, "is_closed": False,
        "reason": "Test NSE session is open.", "session_date": "2026-12-09",
        "calendar_verified": True,
    })


def _socket_state(**overrides):
    symbols = {
        "NSE:RELIANCE-EQ": {
            "quote_seen": True,
            "quote_age_seconds": 1.2,
            "last_trade_age_seconds": 2.0,
            "quote_fresh": True,
            "last_trade_fresh": True,
            "candles": {
                "1m": {"candles": 12, "completed_candles": 10, "latest_completed_timestamp": 100, "latest_completed_age_seconds": 4, "latest_volume_baseline_valid": True},
                "5m": {"candles": 8, "completed_candles": 7, "latest_completed_timestamp": 90, "latest_completed_age_seconds": 20, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
                "15m": {"candles": 3, "completed_candles": 2, "latest_completed_timestamp": 60, "latest_completed_age_seconds": 80, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
            },
        },
        "NSE:HDFCBANK-EQ": {
            "quote_seen": True,
            "quote_age_seconds": 40.0,
            "last_trade_age_seconds": 45.0,
            "quote_fresh": False,
            "last_trade_fresh": False,
            "candles": {},
        },
    }
    state = {
        "status": "CONNECTED",
        "connected": True,
        "recovery_required": False,
        "reconnect_gap_detected": False,
        "last_message_at": 990,
        "messages_received": 125,
        "symbols_expected": 2,
        "symbols_seen": 2,
        "message_queue_diagnostics": {"last_queue_age_ms": 1.0, "oldest_pending_age_ms": 0.0, "pending": 0, "overflow_latched": False},
        "symbol_health": symbols,
        "local_1m_candle_symbols": 1,
        "local_5m_candle_symbols": 1,
        "local_15m_candle_symbols": 1,
        "candle_build_progress": {
            "stage": "INITIAL_PASS_COMPLETE",
            "initial_pass_complete": True,
            "initial_pass_completed_at": 999.0,
            "initial_15m_construction_complete": True,
            "initial_15m_construction_completed_at": 998.0,
            "symbols_total": 2,
            "timeframe_symbols_checked": {"1m": 2, "5m": 2, "15m": 2},
            "validation": {"status": "COMPLETE", "completed_at": 999.0},
        },
    }
    state.update(overrides)
    return state


def test_data_feed_quality_reports_quote_trade_and_candle_coverage_without_entry_authority():
    result = api._build_data_feed_quality(_socket_state(), now_epoch=1000, expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"])

    from services.market_data import WATCHLIST
    assert result["equity_universe_size"] == len(WATCHLIST)
    assert result["equity_universe_name"] == "NIFTY 50"
    assert result["status"] == "DEGRADED"
    assert result["scanner_feed_status"] == "DEGRADED"
    assert result["scanner_missing_5m_symbols"] == ["NSE:HDFCBANK-EQ"]
    assert "NO_COMPLETED_LOCAL_5M_BAR" in result["scanner_missing_5m_reasons"]["NSE:HDFCBANK-EQ"]
    assert "stale/missing quotes" in result["scanner_feed_reason"]
    assert result["scanner_missing_15m_symbols"] == []
    assert result["fresh_quote_symbols"] == 1
    assert result["fresh_last_trade_symbols"] == 1
    assert result["equity_fresh_last_trade_symbols"] == 1
    # Both explicitly expected symbols are equities; index diagnostics are separate.
    assert result["equity_expected_trade_symbols"] == 2
    assert result["index_fresh_last_trade_symbols"] == 0
    assert result["index_expected_trade_symbols"] == 0
    assert result["index_missing_last_trade_symbols"] == []
    assert result["quote_coverage_pct"] == 50.0
    assert result["last_message_age_seconds"] == 10.0
    candle_diag = result["feed_diagnostics"]["candles"]
    assert candle_diag["expected_symbols"] == 2
    assert candle_diag["required_15m_symbols_count"] == 2
    assert candle_diag["symbols_with_live_local_15m_candle_records"] == ["NSE:RELIANCE-EQ"]
    assert candle_diag["symbols_with_valid_local_15m"] == ["NSE:RELIANCE-EQ"]
    reliance = next(row for row in result["symbols"] if row["symbol"] == "NSE:RELIANCE-EQ")
    hdfcbank = next(row for row in result["symbols"] if row["symbol"] == "NSE:HDFCBANK-EQ")
    assert "volume_baseline_valid" not in reliance["candles"]["5m"]
    assert hdfcbank["candles"]["1m"]["candles"] == 0
    assert result["rest_requests_made"] == 0
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False



def test_data_feed_quality_parses_iso_socket_message_timestamp_and_exposes_history_provenance():
    from datetime import datetime, timezone

    state = _socket_state(
        last_message_at=datetime.fromtimestamp(990, timezone.utc).isoformat()
    )
    state["symbol_health"]["NSE:RELIANCE-EQ"]["candles"]["5m"]["latest_timestamp_source"] = "EXCHANGE_LAST_TRADE_TIME"
    state["symbol_health"]["NSE:RELIANCE-EQ"]["candles"]["5m"]["latest_volume_source"] = "FYERS_CUMULATIVE_DELTA"
    state["symbol_health"]["NSE:RELIANCE-EQ"]["candles"]["5m"]["history_bootstrap"] = {
        "completed_candles": 8,
        "latest_completed_timestamp": 900,
        "latest_completed_age_seconds": 60,
        "source": "FYERS_HISTORY_BOOTSTRAP",
    }
    result = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )
    assert result["last_message_age_seconds"] == 10.0
    reliance = next(row for row in result["symbols"] if row["symbol"] == "NSE:RELIANCE-EQ")
    assert reliance["candles"]["5m"]["history_bootstrap"]["source"] == "FYERS_HISTORY_BOOTSTRAP"
    assert reliance["candles"]["5m"]["timestamp_source"] == "EXCHANGE_LAST_TRADE_TIME"
    assert "volume_source" not in reliance["candles"]["5m"]

def test_data_feed_quality_marks_healthy_only_when_transport_and_coverage_are_healthy():
    state = _socket_state()
    hdfc = state["symbol_health"]["NSE:HDFCBANK-EQ"]
    hdfc["quote_fresh"] = True
    hdfc["quote_age_seconds"] = 1.0
    hdfc["last_trade_fresh"] = True
    hdfc["last_trade_age_seconds"] = 1.0
    hdfc["candles"] = {
        "5m": {"candles": 2, "completed_candles": 1, "latest_completed_age_seconds": 30, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
        "15m": {"candles": 2, "completed_candles": 1, "latest_completed_age_seconds": 90, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
    }
    result = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )

    assert result["status"] == "HEALTHY"
    assert result["live_feed_status"] == "HEALTHY"
    assert result["scanner_feed_status"] == "VALID"
    assert result["scanner_missing_5m_symbols"] == []
    assert result["scanner_missing_15m_symbols"] == []
    assert result["quote_coverage_pct"] == 100.0


def test_initial_15m_construction_progress_is_diagnostic_not_a_universe_gate():
    state = _socket_state()
    for row in state["symbol_health"].values():
        row["quote_fresh"] = True
        row["quote_age_seconds"] = 1.0
        row["last_trade_fresh"] = True
        row["last_trade_age_seconds"] = 1.0
        row["candles"] = {
            "1m": {"candles": 12, "completed_candles": 10, "latest_completed_age_seconds": 4, "latest_volume_baseline_valid": True},
            "5m": {"candles": 8, "completed_candles": 7, "latest_completed_age_seconds": 20, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
            "15m": {"candles": 3, "completed_candles": 2, "latest_completed_age_seconds": 80, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
        }
    state["candle_build_progress"] = {
        "stage": "BUILDING_15M",
        "initial_pass_complete": False,
        "initial_pass_completed_at": None,
        "initial_15m_construction_complete": False,
        "initial_15m_construction_completed_at": None,
        "symbols_total": 2,
        "timeframe_symbols_checked": {"1m": 2, "5m": 2, "15m": 1},
        "validation": {"status": "PENDING"},
    }

    waiting = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )

    assert waiting["live_feed_status"] == "HEALTHY"
    assert waiting["status"] == "HEALTHY"
    assert waiting["scanner_feed_status"] == "VALID"
    assert waiting["candle_construction_gate"]["status"] == "WAITING_FOR_15M_CONSTRUCTION"
    assert waiting["candle_construction_gate"]["symbols_checked_15m"] == 1
    assert "construction is still in progress" in waiting["candle_construction_gate"]["reason"]



def test_data_feed_quality_distinguishes_disconnected_and_recovery_states():
    disconnected = api._build_data_feed_quality(
        _socket_state(connected=False, status="DISCONNECTED"), now_epoch=1000
    )
    recovering = api._build_data_feed_quality(
        _socket_state(recovery_required=True), now_epoch=1000
    )

    assert disconnected["status"] == "DISCONNECTED"
    assert recovering["status"] == "DEGRADED"
    assert recovering["recovery_required"] is True
    gap_only = api._build_data_feed_quality(
        _socket_state(recovery_required=False, reconnect_gap_detected=True), now_epoch=1000
    )
    assert gap_only["status"] == "DEGRADED"  # stale symbol coverage remains a real blocker
    assert gap_only["reconnect_gap_detected"] is True
    assert gap_only["live_feed_audit"]["recovery_required"] is False


def test_data_feed_quality_endpoint_uses_socket_snapshot_only(monkeypatch):
    from services import fyers_data_socket

    monkeypatch.setattr(fyers_data_socket, "snapshot", lambda: _socket_state())
    monkeypatch.setattr(
        api, "fetch_live_quotes",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("REST must not be called")),
    )

    result = api.data_feed_quality()

    assert result["status"] == "DEGRADED"
    assert result["scanner_feed_status"] == "DEGRADED"
    assert result["rest_requests_made"] == 0
    assert result["live_orders_enabled"] is False



def test_quiet_last_trade_does_not_degrade_healthy_live_feed_but_scanner_stays_strict():
    state = _socket_state()
    for row in state["symbol_health"].values():
        row["quote_fresh"] = True
        row["quote_age_seconds"] = 1.0
        row["last_trade_fresh"] = False
        row["last_trade_age_seconds"] = 90.0
        row["candles"] = {
            "1m": {"candles": 3, "completed_candles": 2, "latest_completed_age_seconds": 30, "latest_volume_baseline_valid": True},
            "5m": {"candles": 2, "completed_candles": 1, "latest_completed_age_seconds": 30, "latest_volume_baseline_valid": True},
            "15m": {"candles": 2, "completed_candles": 1, "latest_completed_age_seconds": 90},
        }
    result = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )

    assert result["status"] == "HEALTHY"
    assert result["live_feed_status"] == "HEALTHY"
    assert result["live_feed_audit"]["last_message_fresh"] is True
    assert result["scanner_feed_status"] == "VALID"
    assert result["scanner_feed_audit"]["stale_or_missing_last_trades"] == [
        "NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"
    ]
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_last_message_age_is_diagnostic_when_quotes_and_transport_checks_pass():
    state = _socket_state(last_message_at=900)
    for row in state["symbol_health"].values():
        row["quote_fresh"] = True
        row["quote_age_seconds"] = 1.0
    result = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )
    assert result["status"] == "HEALTHY"
    assert result["live_feed_status"] == "HEALTHY"
    assert result["live_feed_audit"]["last_message_fresh"] is False


def test_live_feed_status_is_independent_of_history_bootstrap_and_trade_activity():
    state = _socket_state()
    for row in state["symbol_health"].values():
        row["quote_fresh"] = True
        row["quote_age_seconds"] = 1.0
        row["last_trade_fresh"] = False
        row["last_trade_age_seconds"] = 120.0
        row["candles"] = {
            "5m": {"completed_candles": 0, "latest_completed_age_seconds": None,
                   "history_bootstrap": {"completed_candles": 8, "latest_completed_age_seconds": 30,
                                         "source": "FYERS_HISTORY_BOOTSTRAP"}}
        }
    result = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )
    assert result["status"] == "HEALTHY"
    assert result["scanner_feed_status"] == "VALID"
    assert result["live_feed_audit"]["stale_or_missing_quotes"] == []


def test_fresh_check_requires_quotes_received_after_start_and_completes_valid():
    expected = ["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"]
    baseline = _socket_state(messages_received=125)
    for row in baseline["symbol_health"].values():
        row["quote_received_at"] = 999.0

    started = api._start_data_feed_quality_check(
        baseline, now_epoch=1000, expected_symbols=expected
    )
    assert started["status"] == "RUNNING"
    assert started["socket_restarted"] is False
    assert started["rest_requests_made"] == 0

    waiting = api._apply_fresh_data_feed_check(
        {"entry_authorized": False, "live_orders_enabled": False},
        {**baseline, "last_message_at": 1001.0, "messages_received": 126},
        now_epoch=1002,
    )
    assert waiting["fresh_check_status"] == "RUNNING"
    assert waiting["fresh_check_quotes"] == 0
    assert waiting["fresh_check_expected_symbols"] == 2

    fresh = _socket_state(messages_received=127, last_message_at=1003.0)
    for row in fresh["symbol_health"].values():
        row["quote_received_at"] = 1003.0
        row["quote_fresh"] = True
        row["quote_age_seconds"] = 0.0
    result = api._apply_fresh_data_feed_check(
        {"entry_authorized": False, "live_orders_enabled": False},
        fresh, now_epoch=1004,
    )
    assert result["fresh_check_status"] == "VALID"
    assert result["fresh_check_quotes"] == 2
    assert result["fresh_check_progress_pct"] == 100.0
    assert result["fresh_check_socket_restarted"] is False
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
    api._DATA_FEED_CHECK = None


def test_fresh_check_timeout_can_recover_when_missing_symbol_later_quotes():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    base=datetime(2026,12,9,12,0,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()
    expected=["NSE:RELIANCE-EQ","NSE:HDFCBANK-EQ"]
    state=_socket_state(messages_received=10)
    api._start_data_feed_quality_check(state,now_epoch=base,expected_symbols=expected)
    state["last_message_at"]=base+61
    state["messages_received"]=11
    state["symbol_health"]["NSE:RELIANCE-EQ"]["quote_received_at"]=base+61
    result=api._apply_fresh_data_feed_check({},state,now_epoch=base+61)
    assert result["fresh_check_status"]=="DEGRADED"
    assert result["fresh_check_missing_symbols"]==["NSE:HDFCBANK-EQ"]

    later=_socket_state(messages_received=12,last_message_at=base+70)
    for row in later["symbol_health"].values():
        row["quote_received_at"]=base+70
        row["quote_fresh"]=True
        row["quote_age_seconds"]=0
    recovered=api._apply_fresh_data_feed_check({},later,now_epoch=base+70)
    assert recovered["fresh_check_status"]=="VALID"
    assert recovered["fresh_check_missing_symbols"]==[]
    api._DATA_FEED_CHECK=None

def test_fresh_check_marks_disconnected_without_attempting_reconnect():
    state = _socket_state(connected=False, status="DISCONNECTED")
    started = api._start_data_feed_quality_check(
        state, now_epoch=1000, expected_symbols=["NSE:RELIANCE-EQ"]
    )
    result = api._apply_fresh_data_feed_check({}, state, now_epoch=1001)
    assert started["status"] == "DISCONNECTED"
    assert result["fresh_check_status"] == "DISCONNECTED"
    assert result["fresh_check_socket_restarted"] is False
    api._DATA_FEED_CHECK = None



def test_scanner_startup_waits_until_global_feed_quality_is_valid():
    result = api._apply_scanner_startup_readiness({
        "transport_connected": True,
        "status": "HEALTHY",
        "live_feed_status": "HEALTHY",
        "scanner_feed_status": "DEGRADED",
        "scanner_feed_reason": "2 symbols have no scanner-valid recent 5m candle.",
        "fresh_check_status": "NOT_STARTED",
        "entry_authorized": False,
    })
    assert result["scanner_startup_status"] == "WAITING_FOR_DATA_QUALITY"
    assert "5m candle" in result["scanner_startup_reason"]
    assert result["scanner_startup_entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_scanner_startup_is_ready_only_when_live_and_scanner_feed_quality_pass():
    result = api._apply_scanner_startup_readiness({
        "transport_connected": True,
        "status": "HEALTHY",
        "live_feed_status": "HEALTHY",
        "scanner_feed_status": "VALID",
        "fresh_check_status": "NOT_STARTED",
        "entry_authorized": False,
    })
    assert result["scanner_startup_status"] == "READY"
    assert "Data Feed Quality is VALID" in result["scanner_startup_reason"]
    assert result["scanner_startup_entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_scanner_startup_waits_for_disconnected_or_recovering_socket():
    for payload in (
        {"transport_connected": False},
        {"transport_connected": True, "recovery_required": True},
        {"transport_connected": True, "reconnect_gap_detected": True},
    ):
        result = api._apply_scanner_startup_readiness(payload)
        assert result["scanner_startup_status"] == "WAITING_FOR_SOCKET"
        assert result["scanner_startup_entry_authorized"] is False
        assert result["live_orders_enabled"] is False


def test_automatic_fresh_check_starts_only_after_socket_connect(monkeypatch):
    from services import fyers_data_socket

    api._DATA_FEED_CHECK = None
    disconnected = _socket_state(connected=False, status="CONNECTING")
    monkeypatch.setattr(fyers_data_socket, "snapshot", lambda: disconnected)
    waiting = api.start_automatic_data_feed_quality_check()
    assert waiting["status"] == "WAITING_FOR_SOCKET"
    assert api._DATA_FEED_CHECK is None

    connected = _socket_state(connected=True, status="BOOTSTRAPPING")
    monkeypatch.setattr(fyers_data_socket, "snapshot", lambda: connected)
    started = api.start_automatic_data_feed_quality_check()
    assert started["status"] == "RUNNING"
    assert started["socket_restarted"] is False
    assert started["rest_requests_made"] == 0
    assert api._DATA_FEED_CHECK["baseline_messages_received"] == 125
    assert api._DATA_FEED_CHECK["started_at"] is not None
    api._DATA_FEED_CHECK = None


def test_automatic_fresh_check_is_evaluated_by_quality_endpoint(monkeypatch):
    from services import fyers_data_socket

    api._DATA_FEED_CHECK = None
    connected = _socket_state(connected=True, status="CONNECTED")
    import time
    now = time.time()
    api._start_data_feed_quality_check(
        connected, now_epoch=now-3,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )
    fresh = _socket_state(connected=True, status="CONNECTED",
                          last_message_at=now-1, messages_received=126)
    for row in fresh["symbol_health"].values():
        row["quote_received_at"] = now-1
        row["quote_fresh"] = True
        row["quote_age_seconds"] = 1.0
    monkeypatch.setattr(fyers_data_socket, "snapshot", lambda: fresh)
    result = api.data_feed_quality()
    assert result["fresh_check_status"] == "VALID"
    assert result["fresh_check_quotes"] == 2
    assert result["scanner_startup_status"] in {"WAITING_FOR_DATA_QUALITY", "READY"}
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
    api._DATA_FEED_CHECK = None


def test_feed_status_is_market_closed_not_degraded_outside_nse_session(monkeypatch):
    from datetime import datetime, timezone
    monkeypatch.setattr(api, "_nse_feed_session", lambda now_epoch: {
        "status": "CLOSED_WEEKEND", "market_open": False, "is_closed": True,
        "reason": "NSE cash-equity regular trading is closed on Saturdays and Sundays.",
        "session_date": "2026-12-13", "calendar_verified": True,
    })
    sunday=datetime(2026,12,13,12,0,tzinfo=timezone.utc).timestamp()
    result=api._build_data_feed_quality(
        _socket_state(connected=True,status="CONNECTED"),
        now_epoch=sunday,expected_symbols=["NSE:RELIANCE-EQ"])
    assert result["status"]=="MARKET_CLOSED"
    assert result["live_feed_status"]=="MARKET_CLOSED"
    assert result["market_session"]["status"]=="CLOSED_WEEKEND"
    assert result["feed_diagnostics"]["strategy_session_prefix"]["status"]=="NOT_OBSERVED"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_feed_diagnostics_identify_each_degraded_component():
    result=api._build_data_feed_quality(
        _socket_state(connected=True,recovery_required=True,reconnect_gap_detected=True),
        now_epoch=1000,expected_symbols=["NSE:RELIANCE-EQ","NSE:HDFCBANK-EQ"])
    diag=result["feed_diagnostics"]
    assert diag["transport"]["recovery_required"] is True
    assert diag["transport"]["reconnect_gap_detected"] is True
    assert diag["live_quotes"]["stale_or_missing_symbols"]==["NSE:HDFCBANK-EQ"]
    assert diag["last_trades"]["stale_or_missing_symbols"]==["NSE:HDFCBANK-EQ"]
    assert diag["candles"]["missing_5m_symbols"]==["NSE:HDFCBANK-EQ"]
    assert diag["strategy_session_prefix"]["status"] in {"NOT_OBSERVED","INCOMPLETE","VALID"}
    assert diag["strategy_session_prefix"]["expected_symbols"] == 2
    assert diag["entry_authorized"] is False


def test_reconnect_gap_remains_visible_after_transport_recovery(monkeypatch):
    from services import fyers_data_socket as stream
    monkeypatch.setattr(stream, "_recovery_cancel",
        type("RecoveryFlag", (), {"is_set": lambda self: False})())
    monkeypatch.setattr("routers.api.start_automatic_data_feed_quality_check",
        lambda: {"status": "RUNNING"})
    with stream._LOCK:
        stream._state.update(
            connected=True, status="BOOTSTRAPPING",
            recovery_required=True, reconnect_gap_detected=True,
            last_error="SocketError",
        )
    stream._recover_history_after_connect()
    with stream._LOCK:
        assert stream._state["connected"] is True
        # Socket transport is back, but the missing tick/candle interval has
        # not been reconstructed or validated; keep recovery and the data-gap
        # gate active until fresh local evidence is independently established.
        assert stream._state["recovery_required"] is True
        assert stream._state["reconnect_gap_detected"] is True
        assert stream._state["status"] == "DEGRADED"


def test_fresh_check_reports_market_closed_then_recovers_at_market_open(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    closed_at=datetime(2026,12,13,10,0,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()
    monkeypatch.setattr(api,"_nse_feed_session",lambda now_epoch:{
        "status":"CLOSED_WEEKEND","market_open":False,"is_closed":True,
        "reason":"NSE regular session is closed.","session_date":"2026-12-13",
        "calendar_verified":True})
    state=_socket_state(connected=True,status="CONNECTED",messages_received=10)
    api._start_data_feed_quality_check(state,now_epoch=closed_at-120,
        expected_symbols=["NSE:RELIANCE-EQ","NSE:HDFCBANK-EQ"])
    closed=api._apply_fresh_data_feed_check({},state,now_epoch=closed_at)
    assert closed["fresh_check_status"]=="MARKET_CLOSED"
    assert closed["fresh_check_missing_symbols"]==["NSE:RELIANCE-EQ","NSE:HDFCBANK-EQ"]

    open_at=datetime(2026,12,14,10,0,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()
    monkeypatch.setattr(api,"_nse_feed_session",lambda now_epoch:{
        "status":"OPEN","market_open":True,"is_closed":False,
        "reason":"NSE regular session is open.","session_date":"2026-12-14",
        "calendar_verified":True})
    fresh=_socket_state(connected=True,status="CONNECTED",last_message_at=open_at,
                        messages_received=11)
    for row in fresh["symbol_health"].values():
        row["quote_received_at"]=open_at
        row["quote_fresh"]=True
        row["quote_age_seconds"]=0
    recovered=api._apply_fresh_data_feed_check({},fresh,now_epoch=open_at)
    assert recovered["fresh_check_status"]=="VALID"
    assert recovered["fresh_check_missing_symbols"]==[]
    assert recovered["entry_authorized"] is False
    api._DATA_FEED_CHECK=None



def test_feed_diagnostics_expose_socket_flow_and_symbol_timestamp_provenance():
    state = _socket_state(connected=True, status="CONNECTED")
    state["socket_diagnostics"] = {
        "raw_messages_received": 91, "callback_errors": 2,
        "callback_duration_ms_last": 1.25, "callback_duration_ms_max": 4.5,
        "reconnect_count": 3, "last_reconnect_duration_seconds": 2.0,
        "subscription_requests": {"SymbolUpdate": 52, "DepthUpdate": 50},
        "subscription_acknowledgement": "NOT_EXPOSED_BY_SDK_CALLBACK",
    }
    state["depth_messages_received"] = 40
    state["candle_diagnostics"] = {
        "messages_by_type": {"sf": 50, "if": 10, "dp": 31},
        "accepted_ticks": 55, "rejected_ticks": 5,
        "rejections_by_reason": {"OUT_OF_ORDER_EXCHANGE_TRADE": 3, "STALE_INDEX_EXCHANGE_FEED_TIME": 2},
    }
    state["symbol_health"]["NSE:RELIANCE-EQ"]["timestamp_source"] = "EXCHANGE_LAST_TRADE_TIME"
    state["symbol_health"]["NSE:RELIANCE-EQ"]["last_event_age_seconds"] = 0.5
    state["symbol_health"]["NSE:RELIANCE-EQ"]["depth_age_seconds"] = 1.0
    state["symbol_health"]["NSE:RELIANCE-EQ"]["depth_fresh"] = True
    state["symbol_health"]["NSE:RELIANCE-EQ"]["depth_valid"] = False
    state["symbol_health"]["NSE:RELIANCE-EQ"]["exchange_feed_time"] = 1796800000
    state["symbol_health"]["NSE:RELIANCE-EQ"]["candle_trace"] = {
        "last_message_type": "sf", "last_event": "rejected",
        "last_reason": "OUT_OF_ORDER_EXCHANGE_TRADE",
        "accepted_ticks": 4, "rejected_ticks": 2,
    }
    result = api._build_data_feed_quality(
        state, now_epoch=1796800001,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"])
    diag = result["feed_diagnostics"]["socket"]
    assert diag["raw_messages_received"] == 91
    assert diag["callback_errors"] == 2
    assert diag["reconnect_count"] == 3
    assert diag["accepted_ticks"] == 55
    assert diag["rejections_by_reason"]["OUT_OF_ORDER_EXCHANGE_TRADE"] == 3
    reliance = next(row for row in diag["per_symbol"] if row["symbol"] == "NSE:RELIANCE-EQ")
    assert reliance["timestamp_source"] == "EXCHANGE_LAST_TRADE_TIME"
    assert reliance["last_event_age_seconds"] == 0.5
    assert reliance["depth_fresh"] is True
    assert reliance["depth_valid"] is False
    assert reliance["last_reason"] == "OUT_OF_ORDER_EXCHANGE_TRADE"
    assert reliance["rejected_ticks"] == 2
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False


def test_unresolved_reconnect_gap_keeps_global_quality_degraded():
    state = _socket_state(connected=True, status="CONNECTED",
                          recovery_required=False, reconnect_gap_detected=True)
    for row in state["symbol_health"].values():
        row["quote_fresh"] = True
        row["quote_age_seconds"] = 1.0
        row["last_trade_fresh"] = True
        row["last_trade_age_seconds"] = 1.0
        row["candles"] = {
            "5m": {"candles": 2, "completed_candles": 1,
                   "latest_completed_age_seconds": 30,
                   "latest_volume_baseline_valid": True,
                   "all_constituents_socket_observed": True},
            "15m": {"candles": 2, "completed_candles": 1,
                    "latest_completed_age_seconds": 90,
                    "latest_volume_baseline_valid": True,
                    "all_constituents_socket_observed": True},
        }
    result = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )
    assert result["status"] == "DEGRADED"
    assert result["live_feed_audit"]["recovery_required"] is False
    assert result["reconnect_gap_detected"] is True
    assert result["feed_diagnostics"]["transport"]["reconnect_gap_detected"] is True
    assert "reconnect gap is unresolved" in result["reason"]


def test_socket_dashboard_uses_recent_socket_receipt_as_quote_freshness(monkeypatch):
    import time

    now = time.time()
    monkeypatch.setattr(api, "socket_quotes", lambda: {
        "connected": True,
        "items": [{
            "symbol": "RELIANCE",
            "fyers_symbol": "NSE:RELIANCE-EQ",
            "bid": 100.0, "ask": 100.1, "ltp": 100.05,
            "volume": 1000, "last_trade_timestamp": None,
            "received_at": now, "socket_age_seconds": 0.2,
            "socket_fresh": True, "depth_valid": False, "depth_fresh": False,
        }],
    })

    rows, quality = api._socket_dashboard_quote_snapshot()

    assert len(rows) == 1
    assert rows[0]["quote_fresh"] is True
    assert rows[0]["socket_live"] is True
    assert rows[0]["quote_age_seconds"] == 0.2
    # A fresh transport observation is not a trade-grade quote or entry signal.
    assert rows[0]["quote_valid"] is False
    assert rows[0]["entry_eligible"] is False
    assert quality["entry_authorized"] is False


def test_socket_quotes_returns_full_configured_universe_when_disconnected(monkeypatch):
    from services import fyers_data_socket
    from services.market_data import WATCHLIST

    monkeypatch.setattr(fyers_data_socket, "snapshot", lambda: {
        "status": "DISCONNECTED", "connected": False,
        "recovery_required": False, "last_message_at": None,
    })
    monkeypatch.setattr(fyers_data_socket, "quote_snapshot", lambda *args, **kwargs: None)

    result = api.socket_quotes()

    assert result["symbols_expected"] == len(WATCHLIST)
    assert result["symbols_returned"] == len(WATCHLIST)
    assert result["universe_complete"] is True
    assert len(result["items"]) == len(WATCHLIST)
    assert all(item["socket_fresh"] is False for item in result["items"])
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False



def test_candle_construction_progress_uses_expected_equity_symbol_coverage():
    state = _socket_state(
        local_1m_completed_symbols=999,
        local_5m_completed_symbols=999,
        local_15m_completed_symbols=999,
        candle_build_progress={"active_symbol": "NSE:RELIANCE-EQ", "stage": "BUILDING_1M_5M_15M"},
    )
    result = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )
    progress = result["candle_construction_progress"]
    assert progress["mode"] == "SEQUENTIAL"
    assert progress["worker_count"] == 1
    assert progress["total_symbols"] == 2
    assert progress["active_symbol"] == "NSE:RELIANCE-EQ"
    assert progress["completed_symbols"] == {"1m": 1, "5m": 1, "15m": 1}
    assert progress["percentages"] == {"1m": 50.0, "5m": 50.0, "15m": 50.0}


def test_socket_candle_message_pipeline_uses_one_fifo_worker():
    from services import fyers_data_socket

    assert fyers_data_socket._MESSAGE_QUEUE_WORKERS == 1
    assert len(fyers_data_socket._MESSAGE_QUEUES) == 1
    assert fyers_data_socket._SYMBOL_QUEUE_INDEX
    assert set(fyers_data_socket._SYMBOL_QUEUE_INDEX.values()) == {0}



def test_candle_construction_progress_uses_expected_equity_symbol_coverage():
    state = _socket_state(
        local_1m_completed_symbols=999,
        local_5m_completed_symbols=999,
        local_15m_completed_symbols=999,
        candle_build_progress={"active_symbol": "NSE:RELIANCE-EQ", "stage": "BUILDING_1M_5M_15M"},
    )
    result = api._build_data_feed_quality(
        state, now_epoch=1000,
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:HDFCBANK-EQ"],
    )
    progress = result["candle_construction_progress"]
    assert progress["mode"] == "SEQUENTIAL"
    assert progress["worker_count"] == 1
    assert progress["total_symbols"] == 2
    assert progress["active_symbol"] == "NSE:RELIANCE-EQ"
    assert progress["completed_symbols"] == {"1m": 1, "5m": 1, "15m": 1}
    assert progress["percentages"] == {"1m": 50.0, "5m": 50.0, "15m": 50.0}


def test_socket_candle_message_pipeline_uses_one_fifo_worker():
    from services import fyers_data_socket

    assert fyers_data_socket._MESSAGE_QUEUE_WORKERS == 1
    assert len(fyers_data_socket._MESSAGE_QUEUES) == 1
    assert fyers_data_socket._SYMBOL_QUEUE_INDEX
    assert set(fyers_data_socket._SYMBOL_QUEUE_INDEX.values()) == {0}

def test_one_minute_source_validity_does_not_require_every_clock_minute():
    symbol = "NSE:RELIANCE-EQ"
    rows = {
        symbol: {
            "candles": {
                "1m": {
                    "completed_candles": 22,
                    "latest_completed_age_seconds": 10.0,
                    "latest_quality": {
                        "price_quality": "VALID",
                        "coverage_status": "COMPLETE",
                        "source_provenance": "OBSERVED",
                        "freshness": "FRESH",
                    },
                }
            },
            "local_1m_session_continuity": {
                "completed_minutes": 22,
                "recent_expected_minutes": 30,
                "recent_missing_minutes": 8,
            },
        }
    }

    result = api._candle_quality_coverage(rows, [symbol])

    assert result["1m"]["symbols_with_recent_valid_candle"] == 1
    assert result["1m"]["symbols_with_continuous_source"] == 1
    assert result["1m"]["symbols_missing_continuous_source"] == []
    assert "missing clock minutes remain diagnostics" in result["1m"]["continuity_definition"]



def test_data_feed_quality_validates_preparation_stages_per_symbol(monkeypatch):
    from services import fyers_data_socket, market_data, fyers_history, scanner_data_preparation

    monkeypatch.setattr(market_data, "WATCHLIST", {
        "RELIANCE": "NSE:RELIANCE-EQ",
        "HDFCBANK": "NSE:HDFCBANK-EQ",
    })
    monkeypatch.setattr(fyers_data_socket, "snapshot", lambda: {"connected": True})
    monkeypatch.setattr(api, "_build_data_feed_quality", lambda state: {
        "status": "HEALTHY", "live_feed_status": "HEALTHY",
        "transport_connected": True, "recovery_required": False,
        "reconnect_gap_detected": False,
        "market_session": {"is_closed": False},
        "entry_authorized": False, "live_orders_enabled": False,
    })
    monkeypatch.setattr(fyers_history, "fetch_strategy_history", lambda *a, **k: [])
    def prepare(symbol, rows, observed_at, **kwargs):
        if symbol == "NSE:RELIANCE-EQ":
            return {
                "status": "READY",
                "current_session_cumulative_volume_valid": True,
                "fifteen_minute_fresh": True,
                "historical_volume_baseline_status": "VALID",
            }
        return {"status": "STALE", "reason": "COMPLETED_5M_FEED_STALE"}
    monkeypatch.setattr(scanner_data_preparation, "prepare_intraday_feed", prepare)
    monkeypatch.setattr(api, "_DATA_PREPARATION_CACHE", {"checked_at": 0.0, "payload": None})

    result = api.data_feed_quality()

    assert result["status"] == "VALID"
    assert result["scanner_feed_status"] == "VALID"
    assert result["scanner_startup_status"] == "READY"
    assert result["data_preparation"]["symbols_ready"] == ["NSE:RELIANCE-EQ"]
    assert result["data_preparation"]["symbols_with_stage_failures"]["NSE:HDFCBANK-EQ"] == "COMPLETED_5M_FEED_STALE"
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False

