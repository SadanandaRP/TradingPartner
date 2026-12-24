from services.scanner import validate_trailing_20_sessions, composite_score, rank_candidates


def test_expected_trailing_sessions_returns_chronological_exchange_window(monkeypatch):
    from datetime import date, timedelta
    from routers.strategy import _expected_trailing_sessions

    visited=[]
    def previous_session(day, holidays):
        visited.append(day)
        return day-timedelta(days=1)

    monkeypatch.setattr("routers.strategy.previous_nse_session", previous_session)
    result=_expected_trailing_sessions(date(2026,12,7), [], count=20)

    assert len(result)==20
    assert result==sorted(result)
    assert result[0]=="2026-11-18"
    assert result[-1]=="2026-12-07"
    assert len(visited)==20

def test_exact_trailing_20_session_integrity():
    sessions=[f"D{i}" for i in range(20)]
    counts={day:72 for day in sessions}
    result=validate_trailing_20_sessions(sessions=sessions,bars_by_symbol={"ABC":counts})
    assert result["valid"] and len(result["sessions"])==20
    counts["D3"]=71
    assert not validate_trailing_20_sessions(sessions=sessions,bars_by_symbol={"ABC":counts})["valid"]

def test_composite_and_deterministic_ranking():
    assert composite_score(liquidity_score="80",adr_score="50") == 68
    rows=[
      {"symbol":"BBB","sector":"BANK","liquidity_score":"80","adr_score":"50","tod_rvol":"2","spread_pct":"0.04"},
      {"symbol":"AAA","sector":"BANK","liquidity_score":"80","adr_score":"50","tod_rvol":"2","spread_pct":"0.04"},
    ]
    assert [x["symbol"] for x in rank_candidates(rows)] == ["AAA","BBB"]

def test_instrument_master_rejects_duplicate_symbols():
    from services.scanner import validate_instrument_master
    csv=("symbol,exch,segment,instrument_type,tick_size,min_lot_size,isin,company_name\n"
         "RELIANCE,NSE,NSE_CM,EQUITY,0.05,1,INE002A01018,Reliance\n"
         "RELIANCE,NSE,NSE_CM,EQUITY,0.05,1,INE002A01018,Reliance\n")
    result=validate_instrument_master(csv.encode(),session_date="2026-12-07",
        rolling_20_session_baseline=2)
    assert result["valid"] is False
    assert result["reason"]=="DUPLICATE_INSTRUMENT_SYMBOL"

def _fyers_master_payload(session_date):
    from services.market_data import WATCHLIST
    rows = {}
    tickers = list(WATCHLIST.values())
    tickers += [f"NSE:TEST{i:04d}-EQ" for i in range(500-len(tickers))]
    for i, ticker in enumerate(tickers):
        rows[ticker] = {
            "symTicker": ticker, "exchange": 10, "segment": 10,
            "exInstType": 0, "tradeStatus": 1, "tickSize": "0.05",
            "exSeries": "EQ", "asmGsmVal": "", "upperPrice": "110",
            "lowerPrice": "90", "previousClose": "100", "isCasEligible": True,
            "lastUpdate": session_date,
        }
    return rows


def test_instrument_master_auto_refreshes_from_official_fyers_json(tmp_path, monkeypatch):
    import json
    from datetime import datetime
    from core.time_utils import IST
    import services.scanner as scanner
    session_date = datetime.now(IST).date().isoformat()
    path = tmp_path / "fyers_master.json"
    payload = _fyers_master_payload(session_date)
    monkeypatch.setenv("FYERS_INSTRUMENT_MASTER_JSON_FILE", str(path))
    monkeypatch.delenv("NSE_ACTIVE_EQUITY_BASELINE", raising=False)
    monkeypatch.setattr(scanner, "fetch_instrument_master",
        lambda url: json.dumps(payload).encode("utf-8"))

    result = scanner.load_instrument_tick_sizes()

    assert result["valid"] is True
    assert result["source"] == "FYERS_OFFICIAL_DAILY_NSE_CM_JSON"
    assert result["active_equity_count"] == 500
    from services.market_data import WATCHLIST
    assert len(result["tick_sizes"]) == len(WATCHLIST)
    assert len(result["security_controls"]) == len(WATCHLIST)
    assert result["security_controls_missing"] == []
    assert result["security_controls"]["RELIANCE"]["series"] == "EQ"
    assert path.is_file()


def test_instrument_master_accepts_unchanged_records_with_older_last_update(tmp_path, monkeypatch):
    import json
    from datetime import datetime
    from core.time_utils import IST
    import services.scanner as scanner
    payload = _fyers_master_payload("2026-01-01")
    path = tmp_path / "fyers_master.json"
    monkeypatch.setenv("FYERS_INSTRUMENT_MASTER_JSON_FILE", str(path))
    monkeypatch.delenv("NSE_ACTIVE_EQUITY_BASELINE", raising=False)
    monkeypatch.setattr(scanner, "fetch_instrument_master",
        lambda url: json.dumps(payload).encode("utf-8"))

    result = scanner.load_instrument_tick_sizes()

    assert result["valid"] is True
    from services.market_data import WATCHLIST
    assert len(result["tick_sizes"]) == len(WATCHLIST)
    assert result["active_equity_count"] == 500


def test_instrument_master_keeps_available_symbols_when_watchlist_member_is_missing(tmp_path, monkeypatch):
    import json
    from datetime import datetime
    from core.time_utils import IST
    import services.scanner as scanner
    from services.market_data import WATCHLIST
    session_date = datetime.now(IST).date().isoformat()
    payload = _fyers_master_payload(session_date)
    payload.pop(WATCHLIST["RELIANCE"])
    payload["NSE:EXTRA-TEST-EQ"] = {
        "symTicker": "NSE:EXTRA-TEST-EQ", "exchange": 10, "segment": 10,
        "exInstType": 0, "tradeStatus": 1, "tickSize": "0.05",
        "lastUpdate": session_date,
    }
    monkeypatch.setenv("FYERS_INSTRUMENT_MASTER_JSON_FILE", str(tmp_path / "master.json"))
    monkeypatch.delenv("NSE_ACTIVE_EQUITY_BASELINE", raising=False)
    monkeypatch.setattr(scanner, "fetch_instrument_master",
        lambda url: json.dumps(payload).encode("utf-8"))

    result = scanner.load_instrument_tick_sizes()

    assert result["valid"] is True
    assert "RELIANCE" not in result["tick_sizes"]
    assert "RELIANCE" in result["missing_watchlist_symbols"]
    assert "RELIANCE" in result["security_controls_missing"]
    assert len(result["tick_sizes"]) == len(WATCHLIST) - 1

def test_trailing_sessions_validate_actual_regular_session_timestamps():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from services.scanner import validate_trailing_20_sessions
    ist=ZoneInfo("Asia/Kolkata")
    days=[(datetime(2026,1,1,tzinfo=ist).date()+timedelta(days=i)).isoformat() for i in range(20)]
    stamps={}
    for day in days:
        start=datetime.fromisoformat(day).replace(hour=9,minute=15,tzinfo=ist)
        stamps[day]=[int((start+timedelta(minutes=5*i)).timestamp()) for i in range(72)]
    counts={d:72 for d in days}
    result=validate_trailing_20_sessions(sessions=days,bars_by_symbol={"ABC":counts},
        timestamps_by_symbol={"ABC":stamps})
    assert result["valid"]
    stamps[days[-1]][-1]+=60
    result=validate_trailing_20_sessions(sessions=days,bars_by_symbol={"ABC":counts},
        timestamps_by_symbol={"ABC":stamps})
    assert not result["valid"]
    assert days[-1] in result["timestamp_errors"]["ABC"]

def test_expected_exchange_sessions_cannot_be_replaced_by_older_available_days():
    expected=[f"D{i:02d}" for i in range(20)]
    observed=expected[:-1]+["D-OLD"]
    counts={day:75 for day in observed}
    result=validate_trailing_20_sessions(sessions=observed,bars_by_symbol={"ABC":counts},
        expected_sessions=expected)
    assert result["valid"] is False
    assert result["missing_expected_sessions"]==["D19"]


def test_research_scan_decisions_are_persisted_without_execution(monkeypatch):
    import core.journal as journal
    from routers.strategy import _persist_research_scan_decisions
    events=[]
    monkeypatch.setattr(journal,"append_event",lambda event,payload:events.append((event,payload)))
    result={"status":"RESEARCH_ONLY","market_regime":{"regime":"WEAK_BULLISH"},"signals":[
        {"symbol":"RELIANCE","status":"SIGNAL","side":"LONG","score":81,
         "module_scores":{"momentum":84},"indicators":{"rsi":"62"},
         "trigger_bar_timestamp":1796428500},
        {"symbol":"TCS","status":"REJECTED","reason":"SPREAD_ABOVE_LIMIT"}]}
    persisted=_persist_research_scan_decisions(result)
    assert persisted=={"persisted_decisions":2,"persisted_summary":False}
    assert [x[0] for x in events]==["STRATEGY_SCAN_DECISION","STRATEGY_SCAN_DECISION"]
    assert events[0][1]["module_scores"]=={"momentum":84}
    assert events[0][1]["entry_authorized"] is False
    assert events[0][1]["live_orders_enabled"] is False
    assert events[1][1]["reason"]=="SPREAD_ABOVE_LIMIT"


def test_blocked_research_scan_persists_reason(monkeypatch):
    import core.journal as journal
    from routers.strategy import _persist_research_scan_decisions
    events=[]
    monkeypatch.setattr(journal,"append_event",lambda event,payload:events.append((event,payload)))
    persisted=_persist_research_scan_decisions({"status":"BLOCKED","reason":"NOT_A_TRADING_DAY","signals":[]})
    assert persisted["persisted_summary"] is True
    assert events[0][0]=="STRATEGY_SCAN_SUMMARY"
    assert events[0][1]["reason"]=="NOT_A_TRADING_DAY"
    assert events[0][1]["entry_authorized"] is False

def test_scan_symbol_validation_accepts_entire_configured_watchlist():
    import pytest
    from fastapi import HTTPException
    from routers.strategy import _validated_scan_symbols
    from services.market_data import WATCHLIST

    requested = _validated_scan_symbols(",".join(WATCHLIST.keys()))
    assert requested == list(WATCHLIST.keys())
    assert len(requested) == len(WATCHLIST)

    with pytest.raises(HTTPException) as exc:
        _validated_scan_symbols(",".join(list(WATCHLIST.keys()) + ["UNKNOWN"]))
    assert exc.value.status_code == 400



def test_ranking_covers_all_50_configured_symbols_without_sector_cap_loss():
    from services.market_data import WATCHLIST

    universe_size = len(WATCHLIST)
    rows = [
        {
            "symbol": f"STOCK{i:02d}",
            "sector": f"SECTOR{i % 10}",
            "liquidity_score": "80",
            "adr_score": "70",
            "tod_rvol": "1.5",
            "spread_pct": "0.03",
        }
        for i in range(universe_size)
    ]

    ranked = rank_candidates(rows, sector_cap=5, limit=universe_size)

    assert len(ranked) == universe_size
    assert {row["symbol"] for row in ranked} == {row["symbol"] for row in rows}



def test_daily_prefilter_prepares_reusable_turnover_and_adr_features():
    from routers.strategy import _daily_candidate_prefilter

    daily = [
        {"open": "100", "high": "102", "low": "98", "close": "100", "volume": "1000000"}
        for _ in range(25)
    ]

    features, reason = _daily_candidate_prefilter(
        "RELIANCE", daily, daily, 15
    )

    assert reason is None
    assert features["average_turnover"] == 100000000
    assert features["adr_pct"] == 4
    assert features["adr_score"] == 100
    assert features["relative_strength"] == 50


def test_research_liquidity_score_uses_turnover_and_does_not_rescore_spread():
    from decimal import Decimal
    from routers.strategy import _research_liquidity_score

    score = _research_liquidity_score("50000000", "0.04")
    assert score == Decimal("100")
    low_turnover = _research_liquidity_score("100000", "0.04")
    assert low_turnover < score
    assert _research_liquidity_score("100000", None) == low_turnover


def test_trailing_session_integrity_reports_exact_rejected_session_counts_and_reasons():
    from datetime import date, datetime, timedelta
    from zoneinfo import ZoneInfo
    ist = ZoneInfo("Asia/Kolkata")
    sessions = [(date(2026, 11, 1) + timedelta(days=i)).isoformat() for i in range(20)]
    counts = {day: 75 for day in sessions}
    counts[sessions[4]] = 68
    stamps = {}
    for day in sessions:
        start = datetime.fromisoformat(day).replace(hour=9, minute=15, tzinfo=ist)
        stamps[day] = [int((start + timedelta(minutes=5 * i)).timestamp()) for i in range(75)]
    stamps[sessions[4]][-1] = stamps[sessions[4]][-2]

    result = validate_trailing_20_sessions(
        sessions=sessions, bars_by_symbol={"ABC": counts},
        timestamps_by_symbol={"ABC": stamps}, expected_sessions=sessions,
    )

    assert result["valid"] is False
    assert result["expected_session_count"] == 20
    assert result["observed_session_count"] == 20
    assert result["session_bar_counts"]["ABC"][sessions[4]] == 68
    assert result["rejected_symbols"]["ABC"] == [sessions[4]]
    assert result["rejected_session_reasons"]["ABC"][sessions[4]] == "OUT_OF_ORDER_OR_DUPLICATE_BAR"


def test_trailing_session_integrity_reports_insufficient_bars_without_timestamps():
    sessions = [f"D{i:02d}" for i in range(20)]
    counts = {day: 75 for day in sessions}
    counts[sessions[7]] = 71

    result = validate_trailing_20_sessions(
        sessions=sessions, bars_by_symbol={"ABC": counts}, expected_sessions=sessions,
    )

    assert result["valid"] is False
    assert result["session_bar_counts"]["ABC"][sessions[7]] == 71
    assert result["rejected_session_reasons"]["ABC"][sessions[7]] == "INSUFFICIENT_SESSION_BARS"


def test_default_candidate_ranking_scales_down_to_smaller_configured_universe(monkeypatch):
    from services import market_data

    monkeypatch.setattr(market_data, "WATCHLIST", {"AAA": "NSE:AAA-EQ"})
    rows = [
        {"symbol": "AAA", "sector": "BANKS", "liquidity_score": "90", "adr_score": "80", "tod_rvol": "2", "spread_pct": ".01"},
        {"symbol": "BBB", "sector": "IT", "liquidity_score": "80", "adr_score": "70", "tod_rvol": "2", "spread_pct": ".01"},
    ]
    assert [row["symbol"] for row in rank_candidates(rows)] == ["AAA"]


def test_trailing_session_integrity_excludes_two_recognized_post_close_bars():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    ist = ZoneInfo("Asia/Kolkata")
    days = [(datetime(2026, 1, 1, tzinfo=ist).date() + timedelta(days=i)).isoformat()
            for i in range(20)]
    stamps = {}
    counts = {}
    for day in days:
        start = datetime.fromisoformat(day).replace(hour=9, minute=15, tzinfo=ist)
        regular = [int((start + timedelta(minutes=5 * i)).timestamp()) for i in range(75)]
        stamps[day] = regular
        counts[day] = 75
    last_day = days[-1]
    close_day = datetime.fromisoformat(last_day)
    stamps[last_day].extend([
        int(close_day.replace(hour=15, minute=30, tzinfo=ist).timestamp()),
        int(close_day.replace(hour=15, minute=35, tzinfo=ist).timestamp()),
    ])
    counts[last_day] = 77

    result = validate_trailing_20_sessions(
        sessions=days, bars_by_symbol={"ABC": counts},
        timestamps_by_symbol={"ABC": stamps}, expected_sessions=days,
    )

    assert result["valid"] is True
    assert result["regular_session_bar_counts"]["ABC"][last_day] == 75
    assert len(result["excluded_extended_session_timestamps"]["ABC"][last_day]) == 2


def test_trailing_session_integrity_rejects_unrecognized_extra_bar_after_close():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    ist = ZoneInfo("Asia/Kolkata")
    days = [(datetime(2026, 1, 1, tzinfo=ist).date() + timedelta(days=i)).isoformat()
            for i in range(20)]
    stamps = {}
    counts = {}
    for day in days:
        start = datetime.fromisoformat(day).replace(hour=9, minute=15, tzinfo=ist)
        stamps[day] = [int((start + timedelta(minutes=5 * i)).timestamp()) for i in range(75)]
        counts[day] = 75
    last_day = days[-1]
    stamps[last_day].append(int(datetime.fromisoformat(last_day).replace(
        hour=15, minute=40, tzinfo=ist).timestamp()))
    counts[last_day] += 1

    result = validate_trailing_20_sessions(
        sessions=days, bars_by_symbol={"ABC": counts},
        timestamps_by_symbol={"ABC": stamps}, expected_sessions=days,
    )

    assert result["valid"] is False
    assert result["timestamp_errors"]["ABC"][last_day] == "BAR_OUTSIDE_REGULAR_SESSION_NOT_RECOGNIZED_AS_EXTENDED"


def test_trailing_session_integrity_rejects_more_than_two_extended_bars():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from services.scanner import validate_trailing_20_sessions

    ist = ZoneInfo("Asia/Kolkata")
    days = [(datetime(2026, 1, 1, tzinfo=ist).date() + timedelta(days=i)).isoformat()
            for i in range(20)]
    stamps = {}
    counts = {}
    for day in days:
        start = datetime.fromisoformat(day).replace(hour=9, minute=15, tzinfo=ist)
        stamps[day] = [int((start + timedelta(minutes=5 * i)).timestamp()) for i in range(75)]
        counts[day] = 75
    last = days[-1]
    close = datetime.fromisoformat(last)
    stamps[last].extend([
        int(close.replace(hour=15, minute=30, tzinfo=ist).timestamp()),
        int(close.replace(hour=15, minute=35, tzinfo=ist).timestamp()),
        int(close.replace(hour=15, minute=40, tzinfo=ist).timestamp()),
    ])
    counts[last] += 3

    result = validate_trailing_20_sessions(
        sessions=days, bars_by_symbol={"ABC": counts},
        timestamps_by_symbol={"ABC": stamps}, expected_sessions=days,
    )
    assert result["timestamp_errors"]["ABC"][last] == "TOO_MANY_EXTENDED_SESSION_BARS"


def test_trailing_session_integrity_rejects_fewer_than_72_regular_bars():
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from services.scanner import validate_trailing_20_sessions

    ist = ZoneInfo("Asia/Kolkata")
    days = [(datetime(2026, 1, 1, tzinfo=ist).date() + timedelta(days=i)).isoformat()
            for i in range(20)]
    stamps = {}
    counts = {}
    for day in days:
        start = datetime.fromisoformat(day).replace(hour=9, minute=15, tzinfo=ist)
        stamps[day] = [int((start + timedelta(minutes=5 * i)).timestamp()) for i in range(75)]
        counts[day] = 75
    last = days[-1]
    stamps[last] = stamps[last][:71]
    counts[last] = 71

    result = validate_trailing_20_sessions(
        sessions=days, bars_by_symbol={"ABC": counts},
        timestamps_by_symbol={"ABC": stamps}, expected_sessions=days,
    )
    assert result["timestamp_errors"]["ABC"][last] == "REGULAR_SESSION_BAR_COUNT_OUTSIDE_72_TO_75"


def test_instrument_master_cache_only_mode_fails_with_explicit_preload_reason(tmp_path, monkeypatch):
    import services.scanner as scanner

    monkeypatch.setenv(
        "FYERS_INSTRUMENT_MASTER_JSON_FILE",
        str(tmp_path / "missing-current-session-master.json"),
    )

    def forbidden_network(url):
        raise AssertionError("Scanner cache-only instrument lookup must not fetch the master.")

    monkeypatch.setattr(scanner, "fetch_instrument_master", forbidden_network)

    result = scanner.load_instrument_tick_sizes(allow_network=False)

    assert result["valid"] is False
    assert result["reason"] == "INSTRUMENT_MASTER_PRELOAD_NOT_READY"
    assert "scanner network access is disabled" in result["detail"].lower()
