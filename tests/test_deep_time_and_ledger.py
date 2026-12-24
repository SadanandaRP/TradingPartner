from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import pytest

from core.time_utils import normalize_epoch_seconds, parse_utc_datetime, candle_is_complete
from services.market_data import validate_quote
from services.strategy_engine import aggregate_15m, evaluate_setup
from services.regime_guard import confirm_regime
from core.database import initialize_database, connect
import core.database as database

IST=ZoneInfo("Asia/Kolkata")


@pytest.fixture(autouse=True)
def _paper_guardian_ready(monkeypatch):
    import services.paper_guardian_worker as guardian_worker
    monkeypatch.setattr(guardian_worker, "entry_readiness", lambda **kwargs: {"ready": True, "reason": None})


def _mock_daily_security_master(monkeypatch, tmp_path, symbol_key="ABC"):
    import services.scanner as scanner
    master_path = tmp_path / "daily-security-master.json"
    master_path.write_text("stable test master", encoding="utf-8")
    monkeypatch.setattr(scanner, "load_instrument_tick_sizes", lambda **kwargs: {
        "valid": True, "path": str(master_path), "session_date": "2026-12-24",
        "tick_sizes": {symbol_key: "0.05"},
        "security_controls": {symbol_key: {
            "trade_status": 1, "series": "EQ", "surveillance_status": "",
            "upper_price": "110", "lower_price": "90",
            "master_session_date": "2026-12-24",
        }},
        "security_controls_missing": [],
    })
    return master_path


def _mock_exit_observation(monkeypatch, symbol, bid, ask, now, *,
                           depth_received_at=None, ltp=None, size=10000):
    from services import quote_snapshot_store
    depth_time = now if depth_received_at is None else depth_received_at
    quote_row = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DATA_SOCKET",
        "bid": str(bid), "ask": str(ask), "ltp": ltp, "volume": 0,
        "last_trade_timestamp": None, "received_at": now,
    }
    depth_row = {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS_DEPTH_SOCKET",
        "valid": True, "bid": str(bid), "ask": str(ask), "received_at": depth_time,
        "bids": [{"price": str(bid), "size": size}],
        "asks": [{"price": str(ask), "size": size}],
    }
    monkeypatch.setattr(quote_snapshot_store, "read_quotes",
        lambda symbols, max_age_seconds=15: {symbol: quote_row})
    monkeypatch.setattr(quote_snapshot_store, "read_depths",
        lambda symbols, max_age_seconds=15: {symbol: depth_row})
    return {
        "symbol": symbol, "fyers_symbol": symbol, "source": "FYERS",
        "quote_source": "FYERS_QUOTE_SNAPSHOT_STORE",
        "upstream_source": "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT",
        "bid": str(bid), "ask": str(ask), "ltp": ltp, "volume": 0,
        "timestamp": None, "last_trade_timestamp": None,
        "response_received_at": now, "quote_received_at": now,
        "depth_snapshot_received_at": depth_time, "snapshot_received_at": depth_time,
        "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
        "bid_top_qty": size, "ask_top_qty": size,
        "bid_levels": [{"price": str(bid), "size": size}],
        "ask_levels": [{"price": str(ask), "size": size}],
    }


def _seed_weekly_risk_state():
    import json
    from core.database import connect
    current = datetime.now(IST).date().isocalendar()
    state = {
        "week_key": f"{current.year}-W{current.week:02d}",
        "starting_equity": "100000", "loss_pct": "0", "halted": False,
    }
    with connect() as db:
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
                   ("paper_weekly_risk_state", json.dumps(state)))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES(?,?)",
                   ("paper_account_starting_capital", "100000"))

def test_epoch_normalization_and_timezone_rules():
    stamp=int(datetime(2026,12,7,9,15,tzinfo=IST).timestamp())
    assert normalize_epoch_seconds(stamp*1000)==stamp
    with pytest.raises(ValueError):normalize_epoch_seconds(float("nan"))
    with pytest.raises(ValueError):parse_utc_datetime(datetime(2026,12,7,9,15),naive_timezone=None)

def test_candle_completion_requires_full_interval():
    start=datetime(2026,12,7,9,15,tzinfo=IST)
    ts=int(start.timestamp())
    assert candle_is_complete(ts,300,now=start+timedelta(minutes=5))
    assert not candle_is_complete(ts,300,now=start+timedelta(minutes=4,seconds=59))

def test_quote_timestamp_future_values_are_rejected():
    now=1796428800
    ok=validate_quote(bid=100,ask=100.02,ltp=100.01,volume=1000,timestamp=now,now=now)
    bad=validate_quote(bid=100,ask=100.02,ltp=100.01,volume=1000,timestamp=now+1,now=now)
    assert ok["quote_fresh"] is True
    assert bad["quote_valid"] is False
    assert "FUTURE_LAST_TRADE_TIMESTAMP" in bad["quality_reasons"]

def _bar(ts,price):
    return {"timestamp":ts,"open":str(price),"high":str(price+1),"low":str(price-1),
            "close":str(price+.5),"volume":"1000"}

def test_15m_aggregation_never_bridges_missing_or_partial_5m_bars():
    start=int(datetime(2026,12,7,9,15,tzinfo=IST).timestamp())
    complete=[_bar(start+i*300,100+i) for i in range(3)]
    assert len(aggregate_15m(complete))==1
    assert aggregate_15m(complete[:2])==[]
    assert aggregate_15m([complete[0],complete[2],_bar(start+600,103)])==[]
    with pytest.raises(ValueError,match="not aligned"):
        aggregate_15m([_bar(start+1,100)])

def test_strategy_setup_rejects_candles_crossing_session_boundary():
    start=int(datetime(2026,12,4,9,15,tzinfo=IST).timestamp())
    bars5=[_bar(start+i*300,100+i*.1) for i in range(60)]
    start15=int(datetime(2026,12,4,9,15,tzinfo=IST).timestamp())
    bars15=[_bar(start15+i*900,100+i*.5) for i in range(30)]
    previous_day=int(datetime(2026,12,4,15,10,tzinfo=IST).timestamp())
    next_day=int(datetime(2026,12,7,9,15,tzinfo=IST).timestamp())
    setup=[_bar(previous_day+i*300,110+i*.1) for i in range(5)]
    setup += [_bar(next_day+i*300,111+i*.1) for i in range(5)]
    result=evaluate_setup("ABC",bars5,bars15,tick_size=".05",obstacles=["120"],
        adr_abs="10",day_range="1",session_candles=setup)
    assert result["reason"]=="CROSS_SESSION_SETUP_WINDOW"

def test_regime_hysteresis_requires_two_new_monotonic_15m_bars(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"regime.db")})())
    initialize_database()
    first=confirm_regime("STRONG_BULLISH","2026-12-07",1796634900)
    duplicate=confirm_regime("STRONG_BULLISH","2026-12-07",1796634900)
    second=confirm_regime("STRONG_BULLISH","2026-12-07",1796635800)
    repeated=confirm_regime("STRONG_BULLISH","2026-12-07",1796635800)
    old=confirm_regime("STRONG_BULLISH","2026-12-07",1796634900)
    assert first["confirmed"] is False and first["confirmations"]==1
    assert duplicate["reason"]=="DUPLICATE_OR_OUT_OF_ORDER_BAR"
    assert second["confirmed"] is True
    assert repeated["confirmed"] is True
    assert old["reason"]=="DUPLICATE_OR_OUT_OF_ORDER_BAR"

def test_regime_guard_rejects_session_date_mismatch(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"date.db")})())
    initialize_database()
    result=confirm_regime("STRONG_BULLISH","2026-12-08",1796634900)
    assert not result["confirmed"]
    assert result["reason"]=="INVALID_SESSION_OR_15M_BAR_TIMESTAMP"

def test_paper_open_and_close_journal_are_atomic_and_close_is_idempotent(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"paper.db")})())
    initialize_database()
    from services.paper_broker import open_position,close_position
    from core.journal import verify_chain
    import services.market_session as market_session
    monkeypatch.setattr(market_session,"market_session_status",lambda *args,**kwargs:{
        "calendar_verified":True,"is_trading_day":True,"market_open":True,"clock_verified":True})
    pos=open_position("NSE:ABC-EQ","LONG",100,"99","100","95","125",
        session_key="strategy_entry:2026-12-07:ABC",tick_size=".05")
    now=datetime.now(timezone.utc).timestamp()
    exit_snapshot=_mock_exit_observation(monkeypatch,"NSE:ABC-EQ","105","106",now,ltp="105.5")
    close_position(pos["position_id"],"105","106","TEST_CLOSE",quote_snapshot=exit_snapshot)
    with pytest.raises(ValueError,match="already closed"):
        close_position(pos["position_id"],"105","106","DUPLICATE_CLOSE",quote_snapshot=exit_snapshot)
    with pytest.raises(ValueError,match="ONE_ENTRY_PER_SYMBOL_PER_DAY"):
        open_position("NSE:ABC-EQ","LONG",1,"99","100","95","115",session_key="strategy_entry:2026-12-07:ABC",tick_size=".05")
    assert verify_chain()["valid"] is True
    with connect() as db:
        assert db.execute("SELECT COUNT(*) FROM journal").fetchone()[0]==2
        assert db.execute("SELECT status FROM positions").fetchone()[0]=="CLOSED"

def test_failed_open_journal_append_rolls_back_position_and_event(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"atomic.db")})())
    initialize_database()
    import services.paper_broker as broker
    def fail(*args,**kwargs):raise RuntimeError("journal unavailable")
    monkeypatch.setattr(broker,"append_event_in_transaction",fail)
    with pytest.raises(RuntimeError,match="journal unavailable"):
        broker.open_position("NSE:ABC-EQ","LONG",1,"99","100","95","115",tick_size=".05")
    with connect() as db:
        assert db.execute("SELECT COUNT(*) FROM positions").fetchone()[0]==0
        assert db.execute("SELECT COUNT(*) FROM journal").fetchone()[0]==0

def test_daily_risk_clock_rejects_naive_datetime():
    from services.risk import daily_paper_stats
    with pytest.raises(ValueError,match="timezone-aware"):
        daily_paper_stats(datetime(2026,12,7,10,0))

def test_market_intelligence_helpers_accept_epoch_milliseconds():
    from services.market_intelligence import _completed_intraday, _completed_daily
    from datetime import date
    start=int(datetime(2026,12,7,9,15,tzinfo=IST).timestamp())
    intraday={"timestamp":start*1000,"open":"100","high":"101","low":"99","close":"100","volume":"10"}
    now=datetime(2026,12,7,9,20,tzinfo=IST)
    assert _completed_intraday([intraday],5,now)==[intraday]
    daily={"timestamp":start*1000,"open":"100","high":"101","low":"99","close":"100","volume":"10"}
    assert _completed_daily([daily],date(2026,12,7),False)==[]
    assert _completed_daily([daily],date(2026,12,7),True)==[daily]

def test_scanner_bar_freshness_rejects_a_full_old_interval():
    from routers.strategy import _bar_feed_fresh
    start=int(datetime(2026,12,7,9,15,tzinfo=IST).timestamp())
    bars=[_bar(start,100)]
    # Candle ends at 09:20; it is fresh at 09:20:30 but too old at 09:22.
    assert _bar_feed_fresh(bars,5,datetime(2026,12,7,9,20,30,tzinfo=IST),60)
    assert not _bar_feed_fresh(bars,5,datetime(2026,12,7,9,22,tzinfo=IST),60)

def test_previous_nse_session_skips_weekends_and_holidays():
    from datetime import date
    from services.exchange_calendar import previous_nse_session
    # Monday after a Friday exchange holiday and the weekend.
    assert previous_nse_session(date(2026,12,7),{"2026-12-04"})==date(2026,12,3)
    assert previous_nse_session(date(2026,12,8),set())==date(2026,12,7)

def test_journal_rejects_naive_created_at_and_exchange_calendar_rejects_datetime(tmp_path,monkeypatch):
    from core.journal import append_event_in_transaction
    from services.exchange_calendar import previous_nse_session
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"journal-time.db")})())
    initialize_database()
    with pytest.raises(ValueError,match="timezone-aware"):
        with connect() as db:
            db.execute("BEGIN IMMEDIATE")
            append_event_in_transaction(db,"BAD_TIMESTAMP",{},created_at=datetime(2026,12,5,10,0))
    with pytest.raises(ValueError,match="without a time component"):
        previous_nse_session(datetime(2026,12,5,10,0),set())

def test_exchange_calendar_requires_current_year_and_date_only(tmp_path,monkeypatch):
    import json
    from services.exchange_calendar import load_nse_holidays,is_nse_trading_day
    holiday_file=tmp_path/"holidays.json"
    holiday_file.write_text(json.dumps({"exchange":"NSE","holidays":["2027-01-26"]}),encoding="utf-8")
    monkeypatch.setenv("NSE_HOLIDAYS_FILE",str(holiday_file))
    result=load_nse_holidays()
    assert result["available"] is False
    assert result["reason"]=="NSE_HOLIDAY_CALENDAR_STALE"
    with pytest.raises(ValueError,match="without a time component"):
        is_nse_trading_day(datetime(2026,12,5,10,0))

def test_session_guard_uses_strict_exchange_date_validation():
    from services.session_guard import is_nse_trading_day
    with pytest.raises(ValueError,match="without a time component"):
        is_nse_trading_day(datetime(2026,12,5,10,0),set())

def test_regime_hysteresis_resets_when_a_completed_15m_bar_was_missed(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"regime-gap.db")})())
    initialize_database()
    first=confirm_regime("STRONG_BULLISH","2026-12-07",1796634900)
    skipped=confirm_regime("STRONG_BULLISH","2026-12-07",1796636700)
    assert first["confirmations"]==1 and not first["confirmed"]
    assert skipped["confirmations"]==1 and not skipped["confirmed"]

def test_quote_age_accepts_aware_datetime_now():
    from services.market_data import quote_age_seconds
    now=datetime(2026,12,7,10,0,tzinfo=IST)
    stamp=int((now-timedelta(seconds=7)).timestamp())
    assert quote_age_seconds(stamp,now=now)==7.0
    assert quote_age_seconds(stamp,now=datetime(2026,12,7,10,0)) is None


def test_protective_stop_rounds_long_down_and_short_up_to_tick():
    from decimal import Decimal
    from services.paper_guardian import round_protective_stop
    assert round_protective_stop("101.239",".05","LONG")==Decimal("101.20")
    assert round_protective_stop("101.239",".05","SHORT")==Decimal("101.25")

def test_paper_open_rejects_prices_off_instrument_tick(tmp_path,monkeypatch):
    import pytest
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"tick.db")})())
    initialize_database()
    from services.paper_broker import open_position
    with pytest.raises(ValueError,match="tick size"):
        open_position("NSE:ABC-EQ","LONG",1,"99.00","100.00","95.02","110.00",tick_size=".05")

def test_strategy_entry_rejects_incomplete_evidence_before_persisting(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"strategy-atomic.db")})())
    initialize_database()
    import services.paper_broker as broker
    with pytest.raises(ValueError,match="STRATEGY_MANAGED_ENTRY_REQUIRES_SESSION_AND_FINAL_MARKET_VALIDATION"):
        broker.open_position("NSE:ABC-EQ","LONG",1,"99","100","95","115",
            strategy_managed=True,tick_size=".05",
            entry_metadata={"score":"80","module_scores":{"momentum":"90"}})
    with connect() as db:
        assert db.execute("SELECT COUNT(*) FROM positions").fetchone()[0]==0
        assert db.execute("SELECT COUNT(*) FROM journal").fetchone()[0]==0


def test_strategy_entry_requires_final_quote_and_full_evidence_before_persisting(tmp_path,monkeypatch):
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"strategy-event.db")})())
    initialize_database()
    from services.paper_broker import open_position
    with pytest.raises(ValueError,match="STRATEGY_MANAGED_ENTRY_REQUIRES_QUOTE_SNAPSHOT"):
        open_position("NSE:ABC-EQ","LONG",1,"99","100","95","115",
            strategy_managed=True,tick_size=".05",require_market_session=True,
            session_key="paper_entry:2026-12-07:ABC",
            expected_trigger_bar_timestamp=12345,expected_feed_generation=7,
            entry_metadata={"score":"80","module_scores":{"momentum":"90"}})
    with connect() as db:
        assert db.execute("SELECT COUNT(*) FROM positions").fetchone()[0]==0
        assert db.execute("SELECT COUNT(*) FROM journal").fetchone()[0]==0


def test_final_paper_commit_rechecks_fresh_quote_depth_and_exchange_session(tmp_path,monkeypatch):
    import time
    import services.market_session as market_session
    import services.clock_health as clock_health
    monkeypatch.setattr(clock_health,"get_clock_health",lambda:{"status":"VALID"})
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"final-entry.db")})())
    initialize_database()
    _mock_daily_security_master(monkeypatch,tmp_path)
    _seed_weekly_risk_state()
    monkeypatch.setattr(market_session,"market_session_status",lambda *args, **kwargs: {
        "calendar_verified":True,"is_trading_day":True,"market_open":True,
        "entry_window_allowed_by_clock":True,"session_date":"2026-12-07"})
    from services.paper_broker import open_position
    from services import quote_snapshot_store, rolling_indicators, portfolio_observations
    now=time.time()
    quote={"symbol":"ABC","fyers_symbol":"NSE:ABC-EQ","source":"FYERS","bid":"99.95","ask":"100.00","ltp":"99.98","volume":10000,
        "timestamp":now,"response_received_at":now}
    store_quote={**quote,"source":"FYERS_DATA_SOCKET","last_trade_timestamp":now,"received_at":now}
    monkeypatch.setattr(quote_snapshot_store,"read_quotes",lambda symbols,max_age_seconds=15: {"NSE:ABC-EQ":store_quote})
    monkeypatch.setattr(rolling_indicators,"get_indicator_snapshot",lambda symbol: {
        "status":"READY","indicator_source":"CANDLE_STORE_COMPLETED_CANDLES","atr14":"1.0",
        "feed_generation":7,"latest_5m_timestamp":12345})
    monkeypatch.setattr(portfolio_observations,"current_5m_bar_observation",lambda symbol: {
        "volume":10000,"feed_generation":7,"latest_completed_timestamp":12345})
    monkeypatch.setattr(quote_snapshot_store,"read_depths",lambda symbols,max_age_seconds=15: {
        "NSE:ABC-EQ":{"valid":True,"source":"FYERS_DEPTH_SOCKET","fyers_symbol":"NSE:ABC-EQ",
            "bid":"99.95","ask":"100.00","bid_size":100,"ask_size":100,
            "bids":[{"price":"99.95","size":100}],"asks":[{"price":"100.00","size":100}],
            "received_at":now}})
    position=open_position("NSE:ABC-EQ","LONG",100,"99.95","100.00","98.60","125.00",
        session_key="paper_entry:2026-12-07:ABC",tick_size=".05",
        quote_snapshot=quote,require_market_session=True)
    assert position["status"]=="OPEN"

def test_final_paper_commit_rejects_stale_quote_and_closed_session(tmp_path,monkeypatch):
    import time
    import services.market_session as market_session
    import services.clock_health as clock_health
    import services.rolling_indicators as rolling_indicators
    import services.portfolio_observations as portfolio_observations
    from services import quote_snapshot_store
    from services.paper_broker import open_position

    monkeypatch.setattr(clock_health,"get_clock_health",lambda:{"status":"VALID"})
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"final-entry-block.db")})())
    initialize_database()
    _mock_daily_security_master(monkeypatch,tmp_path)
    _seed_weekly_risk_state()
    now=time.time()
    symbol="NSE:ABC-EQ"
    quote={"symbol":"ABC","fyers_symbol":symbol,"source":"FYERS","bid":"99.95","ask":"100.00",
        "ltp":"99.98","volume":10000,"timestamp":now,"response_received_at":now}
    store_quote={**quote,"source":"FYERS_DATA_SOCKET","last_trade_timestamp":now-30,"received_at":now}
    monkeypatch.setattr(quote_snapshot_store,"read_quotes",lambda symbols,max_age_seconds=15:{symbol:store_quote})
    valid_session={"calendar_verified":True,"is_trading_day":True,"market_open":True,
        "entry_window_allowed_by_clock":True,"session_date":"2026-12-07"}
    monkeypatch.setattr(market_session,"market_session_status",lambda *args, **kwargs:valid_session)
    with pytest.raises(ValueError,match="FINAL_PAPER_QUOTE_EXPIRED_OR_INVALID"):
        open_position(symbol,"LONG",100,"99.95","100.00","98.60","125.00",
            session_key="paper_entry:2026-12-07:ABC",tick_size=".05",
            quote_snapshot=quote,require_market_session=True)

    store_quote={**quote,"source":"FYERS_DATA_SOCKET","last_trade_timestamp":now,"received_at":now}
    monkeypatch.setattr(quote_snapshot_store,"read_quotes",lambda symbols,max_age_seconds=15:{symbol:store_quote})
    monkeypatch.setattr(quote_snapshot_store,"read_depths",lambda symbols,max_age_seconds=15:{
        symbol:{"valid":True,"source":"FYERS_DEPTH_SOCKET","fyers_symbol":symbol,
            "bid":"99.95","ask":"100.00","bid_size":100,"ask_size":100,
            "bids":[{"price":"99.95","size":100}],"asks":[{"price":"100.00","size":100}],
            "received_at":now}})
    monkeypatch.setattr(portfolio_observations,"current_5m_bar_observation",lambda requested:{
        "volume":10000,"feed_generation":7,"latest_completed_timestamp":12345})
    monkeypatch.setattr(rolling_indicators,"get_indicator_snapshot",lambda requested:{
        "status":"READY","indicator_source":"CANDLE_STORE_COMPLETED_CANDLES",
        "atr14":"1.0","feed_generation":7,"latest_5m_timestamp":12345})
    closed_session={"calendar_verified":True,"is_trading_day":False,"market_open":False,
        "entry_window_allowed_by_clock":False,"session_date":"2026-12-07"}
    statuses=iter([valid_session,closed_session])
    monkeypatch.setattr(market_session,"market_session_status",lambda *args, **kwargs:next(statuses))
    with pytest.raises(ValueError,match="FINAL_NSE_MARKET_SESSION_NOT_OPEN"):
        open_position(symbol,"LONG",100,"99.95","100.00","98.60","125.00",
            session_key="paper_entry:2026-12-07:ABC",tick_size=".05",
            quote_snapshot=quote,require_market_session=True)


def test_guardian_peak_r_is_net_of_executable_fees_for_both_sides():
    from decimal import Decimal
    from services.paper_guardian import executable_net_peak_r
    from services.trading_costs import round_trip_cost_per_share
    long_r,long_cost=executable_net_peak_r("LONG","100","102","1",100)
    short_r,short_cost=executable_net_peak_r("SHORT","100","98","1",100)
    expected_long=(Decimal("2")-round_trip_cost_per_share(
        entry_price="100",exit_price="102",quantity=100,side="LONG"))
    expected_short=(Decimal("2")-round_trip_cost_per_share(
        entry_price="100",exit_price="98",quantity=100,side="SHORT"))
    assert long_r==expected_long
    assert short_r==expected_short
    assert long_r<short_r
    assert Decimal("1.55")<long_r<Decimal("2")
    assert long_cost>short_cost>0

def test_journal_rejects_backwards_utc_timestamps(tmp_path,monkeypatch):
    from datetime import datetime,timezone,timedelta
    from core.journal import append_event_in_transaction,verify_chain
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"journal-monotonic.db")})())
    initialize_database()
    first=datetime(2026,12,7,10,0,tzinfo=timezone.utc)
    with connect() as db:
        append_event_in_transaction(db,"FIRST",{},created_at=first)
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        with pytest.raises(ValueError,match="monotonic"):
            append_event_in_transaction(db,"BACKDATED",{},created_at=first-timedelta(seconds=1))
        db.rollback()
    assert verify_chain()["valid"] is True


def test_final_paper_commit_enforces_four_x_mis_margin_cap_after_l2_and_volume_checks(tmp_path,monkeypatch):
    import pytest
    import services.market_session as market_session
    import services.rolling_indicators as rolling_indicators
    import services.portfolio_observations as portfolio_observations
    from services import quote_snapshot_store
    from services.paper_broker import open_position

    now=datetime.now(timezone.utc).timestamp()
    session_day=datetime.now(ZoneInfo("Asia/Kolkata")).date().isoformat()
    symbol="NSE:ABC-EQ"
    quote={"symbol":"ABC","fyers_symbol":symbol,"source":"FYERS",
        "bid":"99.95","ask":"100.00","ltp":"99.98","volume":200000,
        "timestamp":now,"response_received_at":now}
    store_quote={**quote,"source":"FYERS_DATA_SOCKET","last_trade_timestamp":now,"received_at":now}
    monkeypatch.setattr(database,"settings",type("S",(),{"database_path":str(tmp_path/"cash-cap.db")})())
    initialize_database()
    _mock_daily_security_master(monkeypatch,tmp_path)
    _seed_weekly_risk_state()
    import services.clock_health as clock_health
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(market_session,"market_session_status",lambda *args, **kwargs: {
        "calendar_verified":True,"is_trading_day":True,"market_open":True,
        "entry_window_allowed_by_clock":True,"session_date":session_day})
    monkeypatch.setattr(rolling_indicators,"get_indicator_snapshot",lambda requested: {
        "status":"READY","indicator_source":"CANDLE_STORE_COMPLETED_CANDLES",
        "atr14":"0.45","feed_generation":7,"latest_5m_timestamp":12345})
    monkeypatch.setattr(quote_snapshot_store,"read_quotes",lambda symbols,max_age_seconds=15: {symbol:store_quote})
    monkeypatch.setattr(portfolio_observations,"current_5m_bar_observation",lambda requested: {
        "volume":200000,"feed_generation":7,"latest_completed_timestamp":12345})
    monkeypatch.setattr(quote_snapshot_store,"read_depths",lambda symbols,max_age_seconds=15: {
        symbol:{"valid":True,"source":"FYERS_DEPTH_SOCKET","fyers_symbol":symbol,
            "bid":"99.95","ask":"100.00","bid_size":5000,"ask_size":5000,
            "bids":[{"price":"99.95","size":5000}],
            "asks":[{"price":"100.00","size":5000}],"received_at":now}})
    with pytest.raises(ValueError,match="PAPER_MIS_MARGIN_UTILIZATION_CAP_REACHED"):
        open_position(symbol,"LONG",4000,"99.95","100.00","99.55","102.00",
            tick_size=".05",quote_snapshot=quote,require_market_session=True,
            session_key=f"paper_entry:{session_day}:ABC")


def test_database_context_closes_connection_after_transaction(tmp_path, monkeypatch):
    import sqlite3

    monkeypatch.setattr(
        database, "settings",
        type("S", (), {"database_path": str(tmp_path / "closed-context.db")})(),
    )
    initialize_database()
    connection = None
    with connect() as db:
        connection = db
        db.execute("INSERT INTO app_state(key,value) VALUES('context-close','ok')")
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")



def test_final_paper_exit_uses_fresh_l2_receive_time_without_recent_last_trade(tmp_path, monkeypatch):
    import time
    import services.market_session as market_session
    monkeypatch.setattr(
        database, "settings",
        type("S", (), {"database_path": str(tmp_path / "exit-depth-freshness.db")})(),
    )
    initialize_database()
    monkeypatch.setattr(market_session, "market_session_status", lambda *args, **kwargs: {
        "calendar_verified": True, "is_trading_day": True,
        "market_open": True, "clock_verified": True,
    })
    from services.paper_broker import open_position, close_position, positions
    position = open_position(
        "NSE:ABC-EQ", "LONG", 1, "99.95", "100.00", "98.00", "104.00",
        tick_size="0.05",
    )
    now = time.time()
    snapshot = {
        "source": "FYERS", "fyers_symbol": "NSE:ABC-EQ",
        "bid": "99.95", "ask": "100.00", "ltp": None, "volume": 0,
        "timestamp": None, "last_trade_timestamp": None,
        "response_received_at": now, "depth_snapshot_received_at": now,
        "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
        "bid_top_qty": 10, "ask_top_qty": 10,
    }
    result = close_position(
        position["position_id"], "99.95", "100.00", "TEST_EXIT",
        quote_snapshot=snapshot,
    )
    assert result["position_id"] == position["position_id"]
    assert next(row for row in positions() if row["position_id"] == position["position_id"])["status"] == "CLOSED"


def test_final_paper_exit_rejects_stale_depth_even_if_quote_fields_are_present(tmp_path, monkeypatch):
    import time
    import services.market_session as market_session
    monkeypatch.setattr(
        database, "settings",
        type("S", (), {"database_path": str(tmp_path / "exit-depth-stale.db")})(),
    )
    initialize_database()
    monkeypatch.setattr(market_session, "market_session_status", lambda: {
        "calendar_verified": True, "is_trading_day": True,
        "market_open": True, "clock_verified": True,
    })
    from services.paper_broker import open_position, close_position
    position = open_position(
        "NSE:ABC-EQ", "LONG", 1, "99.95", "100.00", "98.00", "104.00",
        tick_size="0.05",
    )
    now = time.time()
    snapshot = {
        "source": "FYERS", "fyers_symbol": "NSE:ABC-EQ",
        "bid": "99.95", "ask": "100.00", "ltp": None, "volume": 0,
        "timestamp": None, "last_trade_timestamp": None,
        "response_received_at": now, "depth_snapshot_received_at": now - 30,
        "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
        "bid_top_qty": 10, "ask_top_qty": 10,
    }
    with pytest.raises(ValueError, match="EXIT_SNAPSHOT_STALE"):
        close_position(
            position["position_id"], "99.95", "100.00", "TEST_EXIT",
            quote_snapshot=snapshot,
        )



def test_protective_auto_stop_can_close_with_clock_health_unverified_but_verified_session_and_depth(tmp_path, monkeypatch):
    import time
    import services.market_session as market_session
    monkeypatch.setattr(
        database, "settings",
        type("S", (), {"database_path": str(tmp_path / "exit-stop-clock-fault.db")})(),
    )
    initialize_database()
    import json
    week = datetime.now(IST).date().isocalendar()
    weekly_state = {
        "week_key": f"{week.year}-W{week.week:02d}",
        "starting_equity": "100000", "loss_pct": "0", "halted": False,
    }
    with connect() as db:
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
        "consecutive_losses": 0, "weekly_loss_pct": 0,
    })
    monkeypatch.setattr(market_session, "market_session_status", lambda *args, **kwargs: {
        "calendar_verified": True, "is_trading_day": True,
        "market_open": True, "clock_verified": False,
    })
    from services.paper_broker import open_position, close_position, positions
    position = open_position(
        "NSE:ABC-EQ", "LONG", 1, "99.95", "100.00", "98.00", "104.00",
        tick_size="0.05",
    )
    now = time.time()
    snapshot = {
        "source": "FYERS_DATA_SOCKET", "fyers_symbol": "NSE:ABC-EQ",
        "bid": "97.95", "ask": "98.00", "ltp": None, "volume": 0,
        "timestamp": None, "last_trade_timestamp": None,
        "response_received_at": now, "depth_snapshot_received_at": now,
        "depth_valid": True, "depth_source": "FYERS_DEPTH_SOCKET",
        "bid_top_qty": 10, "ask_top_qty": 10,
    }
    result = close_position(
        position["position_id"], "97.95", "98.00", "AUTO_STOP",
        quote_snapshot=snapshot,
    )
    assert result["position_id"] == position["position_id"]
    assert next(row for row in positions() if row["position_id"] == position["position_id"])["status"] == "CLOSED"


def test_generated_journal_timestamp_is_clamped_after_clock_moves_backwards(tmp_path, monkeypatch):
    from datetime import datetime, timezone, timedelta
    from core.journal import append_event_in_transaction
    monkeypatch.setattr(
        database, "settings",
        type("S", (), {"database_path": str(tmp_path / "journal-clock-regression.db")})(),
    )
    initialize_database()
    future = datetime.now(timezone.utc) + timedelta(days=1)
    with connect() as db:
        append_event_in_transaction(db, "FIRST", {}, created_at=future)
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        second = append_event_in_transaction(db, "SECOND", {})
    assert second["created_at"] == future.isoformat()
    with connect() as db:
        times = [row["created_at"] for row in db.execute(
            "SELECT created_at FROM journal ORDER BY seq"
        )]
    assert times == [future.isoformat(), future.isoformat()]
