from types import SimpleNamespace
import pytest
import core.database as database
from core.database import initialize_database
from services.entry_authority import authorize_paper_entry
from recovery.kill_switch import activate

@pytest.fixture
def isolated_db(tmp_path,monkeypatch):
    import services.clock_health as clock_health
    monkeypatch.setattr(database,"settings",SimpleNamespace(database_path=str(tmp_path/"authority.db")))
    monkeypatch.setattr(clock_health,"get_clock_health",lambda:{"status":"VALID"})
    initialize_database()

def valid_quote():
    return {"symbol":"ABC","fyers_symbol":"NSE:ABC-EQ","source":"FYERS",
            "last_trade_age_seconds":1,"spread_pct":"0.04","volume":10000,
            "entry_eligible":True,"quote_valid":True,"quote_fresh":True,"bid":"99.95","ask":"100.00",
            "bid_depth_qty":1000,"ask_depth_qty":1000,"bid_top_qty":500,"ask_top_qty":500,
            "depth_valid":True,"depth_source":"FYERS_DEPTH"}

def test_phase_one_authority_stays_blocked_until_health_telemetry_is_verified(isolated_db):
    result=authorize_paper_entry(quote=valid_quote())
    assert result["authorized"] is False
    assert result["live_orders_enabled"] is False
    assert "strategy_health" in result["failed_gates"]

def test_authority_blocks_stale_or_degraded_data(isolated_db):
    q=valid_quote();q["last_trade_age_seconds"]=30
    result=authorize_paper_entry(quote=q)
    assert result["authorized"] is False
    assert "data_quality" in result["failed_gates"]

def test_authority_blocks_kill_switch_and_health_failure(isolated_db):
    from core.database import connect
    with connect() as db: activate(db,level="EXECUTION_GATEWAY",actor="test",reason="freeze")
    result=authorize_paper_entry(quote=valid_quote(),strategy_health="SUSPENDED")
    assert result["authorized"] is False
    assert {"kill_switch","strategy_health"}.issubset(set(result["failed_gates"]))

def test_authority_blocks_calibration_failure_and_non_phase_one(isolated_db):
    assert not authorize_paper_entry(quote=valid_quote(),risk_model_status="CALIBRATION_FAILURE")["authorized"]
    insufficient=authorize_paper_entry(quote=valid_quote(),risk_model_status="INSUFFICIENT_DATA")
    assert insufficient["gates"]["risk_model"]["passed"] is False
    assert "risk_model" in insufficient["failed_gates"]
    assert not authorize_paper_entry(quote=valid_quote(),phase="PHASE_2_TIER_1")["authorized"]

def test_authority_blocks_when_verified_l2_depth_is_unavailable(isolated_db):
    q=valid_quote();q.pop("bid_depth_qty");q.pop("ask_depth_qty")
    result=authorize_paper_entry(quote=q)
    assert result["authorized"] is False
    assert "execution_depth" in result["failed_gates"]

def test_authority_blocks_until_health_monitoring_has_verified_sample_and_telemetry(isolated_db):
    result=authorize_paper_entry(quote=valid_quote())
    assert result["authorized"] is False
    assert result["gates"]["strategy_health"]["reason"]=="REQUIRED_MONITORING_TELEMETRY_UNAVAILABLE"

def test_explicit_health_label_cannot_bypass_verified_health_decision(isolated_db):
    result=authorize_paper_entry(quote=valid_quote(),strategy_health="HEALTHY")
    assert result["authorized"] is False
    assert "strategy_health" in result["failed_gates"]

def test_final_authority_rechecks_exchange_calendar_and_ist_entry_window(isolated_db,monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import services.market_session as market_session
    monkeypatch.setattr(market_session,"load_nse_holidays",
        lambda:{"available":True,"holidays":set(),"path":"test-calendar"})
    inside=datetime(2026,12,7,10,0,tzinfo=ZoneInfo("Asia/Kolkata"))
    outside=datetime(2026,12,7,14,46,tzinfo=ZoneInfo("Asia/Kolkata"))
    kwargs={"quote":valid_quote(),"strategy_health":"HEALTHY",
            "instrument_valid":True,"candles_complete":True}
    allowed=authorize_paper_entry(**kwargs,now=inside)
    blocked=authorize_paper_entry(**kwargs,now=outside)
    assert allowed["gates"]["exchange_session"]["passed"] is True
    assert allowed["gates"]["clock_sync"]["passed"] is True
    assert blocked["gates"]["exchange_session"]["passed"] is False

def test_final_authority_blocks_verified_nse_holiday(isolated_db,monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import services.market_session as market_session
    holiday="2026-12-07"
    monkeypatch.setattr(market_session,"load_nse_holidays",
        lambda:{"available":True,"holidays":{holiday},"path":"test-calendar"})
    result=authorize_paper_entry(quote=valid_quote(),strategy_health="HEALTHY",
        instrument_valid=True,candles_complete=True,
        now=datetime(2026,12,7,10,0,tzinfo=ZoneInfo("Asia/Kolkata")))
    assert result["gates"]["exchange_session"]["passed"] is False


def test_entry_authority_rejects_non_fyers_or_mismatched_symbol_quotes(isolated_db):
    q=valid_quote();q["source"]="DEMO"
    result=authorize_paper_entry(quote=q)
    assert "market_data_source" in result["failed_gates"]
    q=valid_quote();q["fyers_symbol"]="NSE:OTHER-EQ"
    result=authorize_paper_entry(quote=q)
    assert "market_data_source" in result["failed_gates"]

def test_caller_cannot_self_assert_a_valid_risk_model(isolated_db):
    result=authorize_paper_entry(quote=valid_quote(),risk_model_status="VALID",
        entry_kind="MANUAL",candles_required=False,instrument_valid=True)
    assert result["gates"]["risk_model"]["passed"] is False
    assert result["gates"]["risk_model"]["status"]=="INSUFFICIENT_DATA"
    assert result["gates"]["risk_model"]["reason"].startswith("RISK_MODEL_STATUS_NOT_BACKED_BY_VERIFIED_CALIBRATION")

def test_depth_quantities_without_fyers_depth_provenance_do_not_pass(isolated_db):
    quote=valid_quote();quote.pop("depth_source")
    result=authorize_paper_entry(quote=quote)
    assert "execution_depth" in result["failed_gates"]


def test_entry_authority_requires_signed_registry_and_connected_risk_engine(isolated_db):
    result = authorize_paper_entry(
        quote=valid_quote(), entry_kind="MANUAL", candles_required=False,
        instrument_valid=True,
    )
    assert result["gates"]["calibration_evidence"]["passed"] is False
    assert result["gates"]["calibration_evidence"]["status"] == "INSUFFICIENT_DATA"
    assert result["gates"]["portfolio_risk_engine"]["passed"] is False
    assert result["gates"]["paper_release_approval"]["passed"] is False
    assert result["gates"]["paper_release_approval"]["status"] == "NOT_APPROVED"
    assert result["gates"]["risk_model"]["passed"] is False
    assert "calibration_evidence" in result["failed_gates"]
    assert "risk_model" in result["failed_gates"]
    assert result["live_orders_enabled"] is False


def test_automatic_paper_mode_needs_no_per_trade_owner_or_release_approval(isolated_db,monkeypatch):
    import services.entry_authority as authority
    monkeypatch.setattr(authority, "_validated_local_candle_evidence",
        lambda *args, **kwargs: {"valid": True, "reason": None, "source": "TEST_FIXTURE"})
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal
    monkeypatch.setattr(clock_health,"get_clock_health",lambda:{"status":"VALID"})
    monkeypatch.setattr(market_session,"market_session_status",lambda *args,**kwargs:{
        "status":"OPEN","calendar_verified":True,"is_trading_day":True,"market_open":True,
        "entry_window_allowed_by_clock":True,"session_date":"2026-12-07"})
    monkeypatch.setattr(journal,"verify_chain",lambda:{"valid":True})
    result=authorize_paper_entry(
        quote=valid_quote(),instrument_valid=True,candles_complete=True,
        automatic_paper_mode=True)
    assert result["authorized"] is True
    assert result["mode"]=="AUTOMATIC_PAPER_EXPERIMENT"
    assert result["gates"]["paper_mode"]["passed"] is True
    assert result["gates"]["valid_fyers_quote"]["passed"] is True
    assert result["gates"]["symbol_candles"]["passed"] is True
    assert result["gates"]["instrument"]["passed"] is True
    assert result["live_orders_enabled"] is False
    assert result["risk_cap_pct"] == "2.00"
    assert result["max_positions"] == 2


def test_automatic_paper_mode_rechecks_final_entry_window_and_journal(isolated_db,monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import services.entry_authority as authority
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal
    monkeypatch.setattr(authority, "_validated_local_candle_evidence",
        lambda *args, **kwargs: {"valid": True, "reason": None, "source": "TEST_FIXTURE"})
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(journal, "verify_chain", lambda: {"valid": True})
    def session(moment, clock_report=None):
        local = moment.astimezone(ZoneInfo("Asia/Kolkata"))
        allowed = (local.hour, local.minute) < (14, 45)
        return {"status": "OPEN", "calendar_verified": True, "is_trading_day": True, "market_open": True,
                "entry_window_allowed_by_clock": allowed, "session_date": local.date().isoformat()}
    monkeypatch.setattr(market_session, "market_session_status", session)
    inside = datetime(2026, 12, 7, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    outside = datetime(2026, 12, 7, 14, 46, tzinfo=ZoneInfo("Asia/Kolkata"))
    kwargs = {"quote": valid_quote(), "instrument_valid": True,
              "candles_complete": True, "automatic_paper_mode": True}
    assert authorize_paper_entry(**kwargs, now=inside)["authorized"] is True
    blocked = authorize_paper_entry(**kwargs, now=outside)
    assert blocked["authorized"] is False
    assert "exchange_session" in blocked["failed_gates"]


def test_automatic_paper_mode_blocks_broken_journal(isolated_db,monkeypatch):
    import services.entry_authority as authority
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal
    monkeypatch.setattr(authority, "_validated_local_candle_evidence",
        lambda *args, **kwargs: {"valid": True, "reason": None, "source": "TEST_FIXTURE"})
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(market_session, "market_session_status", lambda *args, **kwargs: {
        "status": "OPEN", "calendar_verified": True, "is_trading_day": True, "market_open": True,
        "entry_window_allowed_by_clock": True, "session_date": "2026-12-07"})
    monkeypatch.setattr(journal, "verify_chain", lambda: {"valid": False, "reason": "HASH_MISMATCH"})
    result = authorize_paper_entry(quote=valid_quote(), instrument_valid=True,
        candles_complete=True, automatic_paper_mode=True)
    assert result["authorized"] is False
    assert "journal_integrity" in result["failed_gates"]


def test_automatic_paper_mode_still_blocks_invalid_market_data(isolated_db,monkeypatch):
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(market_session, "market_session_status", lambda *args, **kwargs: {
        "status": "OPEN", "calendar_verified": True, "is_trading_day": True,
        "market_open": True, "entry_window_allowed_by_clock": True,
        "session_date": "2026-12-07"})
    monkeypatch.setattr(journal, "verify_chain", lambda: {"valid": True})
    quote=valid_quote()
    quote["last_trade_age_seconds"]=30
    result=authorize_paper_entry(
        quote=quote,instrument_valid=True,candles_complete=True,
        automatic_paper_mode=True)
    assert result["authorized"] is False
    assert "data_quality" in result["failed_gates"]
    assert result["live_orders_enabled"] is False


def test_automatic_paper_mode_does_not_apply_fixed_spread_ceiling(isolated_db,monkeypatch):
    import services.entry_authority as authority
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal
    monkeypatch.setattr(authority, "_validated_local_candle_evidence",
        lambda *args, **kwargs: {"valid": True, "reason": None, "source": "TEST_FIXTURE"})
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(market_session, "market_session_status", lambda *args, **kwargs: {
        "status": "OPEN", "calendar_verified": True, "is_trading_day": True,
        "market_open": True, "entry_window_allowed_by_clock": True,
        "session_date": "2026-12-07"})
    monkeypatch.setattr(journal, "verify_chain", lambda: {"valid": True})
    quote=valid_quote()
    quote["spread_pct"]="0.25"
    result=authorize_paper_entry(
        quote=quote,instrument_valid=True,candles_complete=True,
        automatic_paper_mode=True)
    assert result["gates"]["valid_fyers_quote"]["passed"] is True
    assert result["gates"]["data_quality"]["passed"] is True
    assert result["authorized"] is True


def test_automatic_paper_mode_rejects_invalid_spread(isolated_db,monkeypatch):
    import services.entry_authority as authority
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal
    monkeypatch.setattr(authority, "_validated_local_candle_evidence",
        lambda *args, **kwargs: {"valid": True, "reason": None, "source": "TEST_FIXTURE"})
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(market_session, "market_session_status", lambda *args, **kwargs: {
        "status": "OPEN", "calendar_verified": True, "is_trading_day": True,
        "market_open": True, "entry_window_allowed_by_clock": True,
        "session_date": "2026-12-07"})
    monkeypatch.setattr(journal, "verify_chain", lambda: {"valid": True})
    quote=valid_quote()
    quote["spread_pct"]="-0.01"
    result=authorize_paper_entry(
        quote=quote,instrument_valid=True,candles_complete=True,
        automatic_paper_mode=True)
    assert result["authorized"] is False
    assert "data_quality" in result["failed_gates"]


def test_final_entry_candle_evidence_uses_only_canonical_candle_store(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import services.entry_authority as authority
    import services.rolling_indicators as rolling_indicators
    from services.entry_authority import _validated_local_candle_evidence
    from services import candle_store

    moment = datetime(2026, 12, 7, 10, 5, tzinfo=ZoneInfo("Asia/Kolkata"))
    expected = int(datetime(2026, 12, 7, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    fifteen_stamp = int(datetime(2026, 12, 7, 9, 45, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    one_ohlcv = [
        (100, 101, 99, 100.5), (100.5, 102, 100, 101),
        (101, 102, 100, 101), (101, 102, 100, 101),
        (101, 102, 100, 101),
    ]
    one_rows = [{
        "timestamp": expected + index * 60, "open": str(o), "high": str(h),
        "low": str(low), "close": str(close), "volume": "100",
        "complete": True, "source": "FYERS_SOCKET_1M",
        "store_ingest_source": "FYERS_SOCKET_CANDLE_BUILDER",
        "volume_baseline_valid": True, "volume_integrity_invalidated": False,
        "feed_generation": 7,
    } for index, (o, h, low, close) in enumerate(one_ohlcv)]
    def five_row(stamp):
        return {
            "timestamp": stamp, "open": "100", "high": "102",
            "low": "99", "close": "101", "volume": "100",
            "complete": True, "source": "LOCAL_1M_AGGREGATION",
            "store_ingest_source": "FYERS_SOCKET_CANDLE_BUILDER",
            "constituent_count": 5, "expected_constituent_count": 5,
            "all_constituents_socket_observed": True,
            "volume_baseline_valid": True, "volume_integrity_invalidated": False,
            "feed_generation": 7,
        }
    five_rows = [five_row(fifteen_stamp + offset * 300) for offset in range(3)]
    five_rows.append(five_row(expected))
    fifteen_row = {
        "timestamp": fifteen_stamp, "open": "100", "high": "102",
        "low": "99", "close": "101", "volume": "300",
        "complete": True, "source": "LOCAL_5M_AGGREGATION",
        "store_ingest_source": "FYERS_SOCKET_CANDLE_BUILDER",
        "constituent_count": 3, "expected_constituent_count": 3,
        "all_constituents_socket_observed": True,
        "volume_baseline_valid": True, "volume_integrity_invalidated": False,
        "feed_generation": 7,
    }
    # Isolate canonical-store provenance; setup recomputation is tested separately.
    monkeypatch.setattr(authority, "_validate_signal_setup_from_candles",
        lambda *args, **kwargs: {"valid": True, "reason": None})
    monkeypatch.setattr(rolling_indicators, "get_indicator_snapshot", lambda symbol: {
        "status": "READY", "indicator_source": "CANDLE_STORE_COMPLETED_CANDLES",
        "feed_generation": 7, "indicator_source_feed_generation": 7,
        "indicator_source_generation": 17, "generation": 17,
        "rolling_sync_status": "SYNCED",
        "indicator_source_timestamps": {"5m": expected, "15m": fifteen_stamp},
        "latest_5m_timestamp": expected, "latest_15m_timestamp": fifteen_stamp,
        "adx14": "22", "ema20": "100", "atr14": "1", "vwap": "101",
        "relative_volume20": "1.2",
    })
    monkeypatch.setattr("services.fyers_data_socket.current_feed_generation", lambda: 7)
    monkeypatch.setattr(candle_store, "read_bundle", lambda *args, **kwargs: {
        "1m": one_rows, "5m": five_rows, "15m": [fifteen_row],
        "active_feed_generation": 7,
        "store_status": "RUNNING", "store_worker_alive": True,
        "overflow_latched": False, "store_last_error": None,
        "store_queue_depth": 0, "store_revision": 17,
    })
    expected_signal = {"indicators": {
        "ema20": "100", "atr14": "1", "vwap": "101",
        "rvol_per_bar": "1.2", "adx15": "22",
    }}
    result = _validated_local_candle_evidence(
        "NSE:RELIANCE-EQ", expected, now=moment, expected_signal=expected_signal,
    )
    assert result["valid"] is True
    assert result["candle_source"] == "CANONICAL_CANDLE_STORE"
    assert result["store_revision"] == 17

def test_final_entry_candle_evidence_fails_closed_when_store_is_unhealthy(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from services.entry_authority import _validated_local_candle_evidence
    from services import candle_store

    moment = datetime(2026, 12, 7, 10, 5, tzinfo=ZoneInfo("Asia/Kolkata"))
    expected = int(datetime(2026, 12, 7, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())
    monkeypatch.setattr(candle_store, "read_bundle", lambda *args, **kwargs: {
        "1m": [], "5m": [], "store_status": "RUNNING",
        "store_worker_alive": True, "overflow_latched": True,
        "store_last_error": None, "store_queue_depth": 0,
    })

    result = _validated_local_candle_evidence(
        "NSE:RELIANCE-EQ", expected, now=moment,
    )

    assert result["valid"] is False
    assert result["reason"] == "CANDLE_STORE_PUBLICATION_OVERFLOW"
