"""Branch-focused tests for scanner policy and instrument-master boundaries."""
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

import services.scanner as scanner
from core.time_utils import IST


def _csv(rows, header="symbol,exch,segment,instrument_type,tick_size,min_lot_size,isin,company_name"):
    return (header + "\n" + "\n".join(rows) + "\n").encode("utf-8")


def _valid_master_payload():
    from services.market_data import WATCHLIST
    tickers = list(WATCHLIST.values())
    tickers += [f"NSE:EXTRA{i:04d}-EQ" for i in range(500 - len(tickers))]
    payload = {}
    for ticker in tickers:
        payload[ticker] = {
            "symTicker": ticker, "exchange": 10, "segment": 10,
            "exInstType": 0, "tradeStatus": 1, "tickSize": "0.05",
        }
    return payload


def _sessions():
    from datetime import timedelta
    from zoneinfo import ZoneInfo
    days = [(datetime(2026, 1, 1, tzinfo=ZoneInfo("Asia/Kolkata")).date()
             + timedelta(days=i)).isoformat() for i in range(20)]
    from datetime import datetime as dt, timedelta as td
    stamps = {}
    for day in days:
        start = dt.fromisoformat(day).replace(hour=9, minute=15, tzinfo=IST)
        stamps[day] = [int((start + td(minutes=5 * i)).timestamp()) for i in range(72)]
    return days, stamps


def test_no_redirect_rejects_redirect():
    handler = scanner._NoRedirect()
    with pytest.raises(ValueError, match="redirected"):
        handler.redirect_request(None, None, 302, "Found", {}, "https://evil.example")


@pytest.mark.parametrize("url", [
    "http://public.fyers.in/file", "https://evil.example/file",
    "https://public.fyers.in:444/file", "https://user@public.fyers.in/file",
    "https://user:pass@public.fyers.in/file",
])
def test_fetch_instrument_master_rejects_unsafe_urls(url):
    with pytest.raises(ValueError):
        scanner.fetch_instrument_master(url)


def test_fetch_instrument_master_reads_only_exact_https_response(monkeypatch):
    class Response:
        def geturl(self):
            return "https://public.fyers.in/master.csv"
        def read(self):
            return b"master"
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False

    class Opener:
        def open(self, request, timeout):
            assert request.full_url == "https://public.fyers.in/master.csv"
            assert timeout == 3
            return Response()

    monkeypatch.setattr(scanner, "build_opener", lambda *handlers: Opener())
    assert scanner.fetch_instrument_master("https://public.fyers.in/master.csv", timeout=3) == b"master"


def test_fetch_instrument_master_rejects_changed_response_url(monkeypatch):
    class Response:
        def geturl(self):
            return "https://public.fyers.in/redirected"
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False

    class Opener:
        def open(self, *args, **kwargs):
            return Response()

    monkeypatch.setattr(scanner, "build_opener", lambda *handlers: Opener())
    with pytest.raises(ValueError, match="redirects"):
        scanner.fetch_instrument_master("https://public.fyers.in/master.csv")


def test_validate_instrument_master_schema_csv_and_row_failures():
    missing = scanner.validate_instrument_master(b"a,b\n1,2", session_date="2026-12-08",
        rolling_20_session_baseline=1)
    assert missing["reason"] == "SCHEMA_MISMATCH"
    invalid_utf = scanner.validate_instrument_master(b"\xff", session_date="2026-12-08",
        rolling_20_session_baseline=1)
    assert invalid_utf["reason"] == "CSV_PARSE_ERROR"

    empty = _csv([",NSE,NSE_CM,EQUITY,0.05,1,ISIN,Name"])
    assert scanner.validate_instrument_master(empty, session_date="2026-12-08",
        rolling_20_session_baseline=1)["reason"] == "EMPTY_SYMBOL"

    for tick in ("bad", "0"):
        result = scanner.validate_instrument_master(
            _csv([f"ABC,NSE,NSE_CM,EQUITY,{tick},1,ISIN,Name"]),
            session_date="2026-12-08", rolling_20_session_baseline=1)
        assert result["reason"] == "INVALID_TICK_SIZE"


def test_validate_instrument_master_baseline_anomaly_and_override():
    data = _csv(["ABC,NSE,NSE_CM,EQUITY,0.05,1,ISIN,Name"])
    missing = scanner.validate_instrument_master(data, session_date="2026-12-08",
        rolling_20_session_baseline=0)
    assert missing["reason"] == "MISSING_ROLLING_BASELINE"
    anomaly = scanner.validate_instrument_master(data, session_date="2026-12-08",
        rolling_20_session_baseline=10)
    assert anomaly["reason"] == "ACTIVE_COUNT_ANOMALY"
    accepted = scanner.validate_instrument_master(data, session_date="2026-12-08",
        rolling_20_session_baseline=10, manual_review_override=True)
    assert accepted["valid"] is True
    assert accepted["manual_review_override"] is True


def test_validate_instrument_master_accepts_normalized_newline_and_ignores_non_cash_rows():
    raw = ("symbol,exch,segment,instrument_type,tick_size,min_lot_size,isin,company_name\\n"
           "ABC,NSE,NSE_CM,EQUITY,0.05,1,ISIN,Name\\n"
           "FUT,NSE,NSE_FO,FUT,0.05,1,ISIN,Futures\\n").encode()
    result = scanner.validate_instrument_master(raw, session_date="2026-12-08",
        rolling_20_session_baseline=1)
    assert result["valid"] is True
    assert result["active_equity_count"] == 1


@pytest.mark.parametrize("row,expected", [
    ({"price":"100","live_margin_per_share":"1","avg_turnover_20d":"60000000","adr14_pct":"2","max_spread_pct":"0.01","mis_leverage":"5"}, "PRICE_RANGE"),
    ({"price":"500","live_margin_per_share":"999","avg_turnover_20d":"60000000","adr14_pct":"2","max_spread_pct":"0.01","mis_leverage":"5"}, "SLOT_MARGIN_CAP"),
    ({"price":"500","live_margin_per_share":"1","avg_turnover_20d":"1","adr14_pct":"2","max_spread_pct":"0.01","mis_leverage":"5"}, "TURNOVER_BELOW_5CR"),
    ({"price":"500","live_margin_per_share":"1","avg_turnover_20d":"60000000","adr14_pct":"1","max_spread_pct":"0.01","mis_leverage":"5"}, "ADR_BELOW_THRESHOLD"),
    ({"price":"500","live_margin_per_share":"1","avg_turnover_20d":"60000000","adr14_pct":"2","max_spread_pct":"0.09","mis_leverage":"5"}, "SPREAD_TOO_WIDE"),
    ({"price":"500","live_margin_per_share":"1","avg_turnover_20d":"60000000","adr14_pct":"2","max_spread_pct":"0.01","mis_leverage":"3"}, "MIS_LEVERAGE"),
    ({"price":"500","live_margin_per_share":"1","avg_turnover_20d":"60000000","adr14_pct":"1","max_spread_pct":"0.01","mis_leverage":"5"}, "ADR_BELOW_THRESHOLD"),
])
def test_screen_equity_rejects_each_screening_gate(row, expected):
    ok, reasons = scanner.screen_equity(row, india_vix="12", slot_margin_cap="100",
        opening_gap_pct="0")
    assert not ok
    assert expected in reasons


def test_screen_equity_accepts_valid_and_rejects_opening_gap_and_low_vix_adr():
    valid = {"price":"500","live_margin_per_share":"50","avg_turnover_20d":"60000000",
             "adr14_pct":"1.3","max_spread_pct":"0.08","mis_leverage":"4"}
    assert scanner.screen_equity(valid, india_vix="10", slot_margin_cap="100",
        opening_gap_pct="3.5")[0] is True
    ok, reasons = scanner.screen_equity(valid, india_vix="12", slot_margin_cap="100",
        opening_gap_pct="4")
    assert not ok and "OPENING_GAP_EXCLUSION" in reasons
    ok, reasons = scanner.screen_equity({**valid, "adr14_pct":"1.3"}, india_vix="12",
        slot_margin_cap="100", opening_gap_pct="0")
    assert not ok and "ADR_BELOW_THRESHOLD" in reasons


@pytest.mark.parametrize("liquidity,adr", [("-1","50"),("101","50"),("50","-1"),("50","101")])
def test_composite_score_rejects_out_of_range_components(liquidity, adr):
    with pytest.raises(ValueError):
        scanner.composite_score(liquidity_score=liquidity, adr_score=adr)


@pytest.mark.parametrize("kwargs", [{"sector_cap":0},{"sector_cap":26},{"limit":0},{"limit":26}])
def test_rank_candidates_rejects_invalid_limits(kwargs):
    with pytest.raises(ValueError):
        scanner.rank_candidates([], **kwargs)


def test_rank_candidates_applies_sector_cap_and_global_limit():
    rows = [
        {"symbol":f"A{i}","sector":"A","liquidity_score":"100","adr_score":"100","tod_rvol":"3","spread_pct":"0.01"}
        for i in range(3)
    ] + [
        {"symbol":"B1","sector":"B","liquidity_score":"90","adr_score":"90","tod_rvol":"2","spread_pct":"0.02"},
    ]
    assert [r["symbol"] for r in scanner.rank_candidates(rows, sector_cap=2, limit=3)] == ["A0","A1","B1"]


def test_trailing_session_validation_rejects_bad_expected_list_and_timestamp_edges():
    invalid = scanner.validate_trailing_20_sessions(sessions=[], bars_by_symbol={},
        expected_sessions=["D1"])
    assert invalid["reason"] == "INVALID_OR_INCOMPLETE_EXPECTED_SESSION_LIST"
    days, stamps = _sessions()
    counts = {day:72 for day in days}
    cases = [
        [1] * 72,
        stamps[days[-1]][:-1],
        stamps[days[-1]] + [stamps[days[-1]][-1] + 300],
        sorted(stamps[days[-1]], reverse=True),
    ]
    for bad in cases:
        result = scanner.validate_trailing_20_sessions(sessions=days,
            bars_by_symbol={"ABC":counts},
            timestamps_by_symbol={"ABC":{**stamps, days[-1]:bad}},
            expected_sessions=days)
        assert not result["valid"]


def test_trailing_session_validation_reports_missing_bars_and_bad_timestamp_types():
    days, stamps = _sessions()
    counts = {day:72 for day in days}
    counts[days[0]] = 71
    result = scanner.validate_trailing_20_sessions(sessions=days,
        bars_by_symbol={"ABC":counts}, timestamps_by_symbol={"ABC":{**stamps, days[-1]:[None]*72}},
        expected_sessions=days)
    assert not result["valid"]
    assert "ABC" in result["rejected_symbols"]
    assert "ABC" in result["timestamp_errors"]


@pytest.mark.parametrize("raw", [b"not-json", b"\xff"])
def test_fyers_json_master_rejects_invalid_json(raw):
    with pytest.raises(ValueError, match="valid UTF-8 JSON"):
        scanner._parse_fyers_json_master(raw, session_date="2026-12-08")


def test_fyers_json_master_rejects_non_dict_and_small_payload():
    for payload in ([], {"one": {}}):
        with pytest.raises(ValueError, match="incomplete"):
            scanner._parse_fyers_json_master(json.dumps(payload).encode(),
                session_date="2026-12-08")


def test_fyers_json_master_filters_bad_rows_and_requires_active_cash_watchlist():
    payload = _valid_master_payload()
    payload["BAD-CONVERSION"] = {"exchange":"bad","segment":10,"exInstType":0,"tradeStatus":1}
    payload["BAD-SEGMENT"] = {"exchange":10,"segment":20,"exInstType":0,"tradeStatus":1}
    payload["BAD-TICKER"] = {"exchange":10,"segment":10,"exInstType":0,"tradeStatus":1,
                              "symTicker":"BSE:WRONG","tickSize":"0.05"}
    payload["BAD-TICK"] = {"exchange":10,"segment":10,"exInstType":0,"tradeStatus":1,
                            "symTicker":"NSE:BAD-TICK","tickSize":"bad"}
    payload["ZERO-TICK"] = {"exchange":10,"segment":10,"exInstType":0,"tradeStatus":1,
                              "symTicker":"NSE:ZERO-TICK","tickSize":"0"}
    payload["NOT-ROW"] = "ignored"
    parsed = scanner._parse_fyers_json_master(json.dumps(payload).encode(),
        session_date="2026-12-08")
    assert parsed["active_equity_count"] == 500


def test_fyers_json_master_rejects_missing_watchlist_and_small_active_universe():
    from services.market_data import WATCHLIST
    payload = _valid_master_payload()
    payload.pop(WATCHLIST["RELIANCE"])
    payload["NSE:REPLACEMENT-EQ"] = {
        "exchange":10,"segment":10,"exInstType":0,"tradeStatus":1,"tickSize":"0.05"}
    with pytest.raises(ValueError, match="missing active watchlist"):
        scanner._parse_fyers_json_master(json.dumps(payload).encode(), session_date="2026-12-08")


def test_load_instrument_tick_sizes_uses_same_day_cache_and_baseline(monkeypatch, tmp_path):
    path = tmp_path / "master.json"
    payload = _valid_master_payload()
    path.write_text(json.dumps(payload), encoding="utf-8")
    now = datetime.now(IST).timestamp()
    import os
    os.utime(path, (now, now))
    monkeypatch.setenv("FYERS_INSTRUMENT_MASTER_JSON_FILE", str(path))
    monkeypatch.setenv("NSE_ACTIVE_EQUITY_BASELINE", "500")
    monkeypatch.setattr(scanner, "fetch_instrument_master",
        lambda url: pytest.fail("same-day cache must not fetch"))
    result = scanner.load_instrument_tick_sizes()
    assert result["valid"] is True
    assert result["baseline_source"] == "CONFIGURED_OPTIONAL"


def test_load_instrument_tick_sizes_rejects_invalid_baseline_and_anomaly(monkeypatch, tmp_path):
    path = tmp_path / "master.json"
    path.write_text(json.dumps(_valid_master_payload()), encoding="utf-8")
    import os
    now = datetime.now(IST).timestamp()
    os.utime(path, (now, now))
    monkeypatch.setenv("FYERS_INSTRUMENT_MASTER_JSON_FILE", str(path))
    monkeypatch.setenv("NSE_ACTIVE_EQUITY_BASELINE", "0")
    assert scanner.load_instrument_tick_sizes()["valid"] is False
    monkeypatch.setenv("NSE_ACTIVE_EQUITY_BASELINE", "1000")
    result = scanner.load_instrument_tick_sizes()
    assert result["reason"] == "ACTIVE_COUNT_ANOMALY"


def test_load_instrument_tick_sizes_refreshes_and_reports_network_failure(monkeypatch, tmp_path):
    path = tmp_path / "missing" / "master.json"
    monkeypatch.setenv("FYERS_INSTRUMENT_MASTER_JSON_FILE", str(path))
    monkeypatch.delenv("NSE_ACTIVE_EQUITY_BASELINE", raising=False)
    monkeypatch.setattr(scanner, "fetch_instrument_master",
        lambda url: json.dumps(_valid_master_payload()).encode())
    result = scanner.load_instrument_tick_sizes()
    assert result["valid"] is True and path.is_file()
    monkeypatch.setattr(scanner, "fetch_instrument_master",
        lambda url: (_ for _ in ()).throw(OSError("offline")))
    path.unlink()
    result = scanner.load_instrument_tick_sizes()
    assert result["valid"] is False
    assert result["reason"] == "INSTRUMENT_MASTER_REFRESH_OR_VALIDATION_FAILED"


def test_validate_instrument_master_empty_csv_and_duplicate_symbols():
    empty = scanner.validate_instrument_master(b"", session_date="2026-12-08",
        rolling_20_session_baseline=1)
    assert empty["reason"] == "SCHEMA_MISMATCH"
    duplicate = _csv([
        "ABC,NSE,NSE_CM,EQUITY,0.05,1,ISIN,Name",
        "abc,NSE,NSE_CM,EQUITY,0.05,1,ISIN,Name",
    ])
    result = scanner.validate_instrument_master(duplicate, session_date="2026-12-08",
        rolling_20_session_baseline=1)
    assert result["reason"] == "DUPLICATE_INSTRUMENT_SYMBOL"


def test_trailing_session_validation_checks_regular_session_time_and_date():
    days, stamps = _sessions()
    counts = {day:72 for day in days}
    from datetime import timedelta
    cases = []
    for hour, minute, day_offset in ((8, 55, 0), (9, 15, 1), (9, 16, 0)):
        start = datetime.fromisoformat(days[-1]).replace(
            hour=hour, minute=minute, tzinfo=IST) + timedelta(days=day_offset)
        cases.append([int((start + timedelta(minutes=5*i)).timestamp()) for i in range(72)])
    for bad in cases:
        result = scanner.validate_trailing_20_sessions(sessions=days,
            bars_by_symbol={"ABC":counts},
            timestamps_by_symbol={"ABC":{**stamps, days[-1]:bad}},
            expected_sessions=days)
        assert not result["valid"]
        assert "ABC" in result["timestamp_errors"]


def test_fyers_master_rejects_universe_with_fewer_than_500_active_equities():
    payload = _valid_master_payload()
    from services.market_data import WATCHLIST
    watchlist = {ticker.upper() for ticker in WATCHLIST.values()}
    for key in list(payload):
        if key.upper() not in watchlist:
            payload[key]["segment"] = 20
    with pytest.raises(ValueError, match="too few active"):
        scanner._parse_fyers_json_master(json.dumps(payload).encode(),
            session_date="2026-12-08")


def test_load_instrument_tick_sizes_recovers_from_corrupt_same_day_cache(monkeypatch, tmp_path):
    path = tmp_path / "master.json"
    path.write_text("{broken", encoding="utf-8")
    monkeypatch.setenv("FYERS_INSTRUMENT_MASTER_JSON_FILE", str(path))
    monkeypatch.delenv("NSE_ACTIVE_EQUITY_BASELINE", raising=False)
    monkeypatch.setattr(scanner, "fetch_instrument_master",
        lambda url: json.dumps(_valid_master_payload()).encode())
    result = scanner.load_instrument_tick_sizes()
    assert result["valid"] is True
    assert json.loads(path.read_text(encoding="utf-8"))





def test_fyers_json_master_rejects_universe_with_500_records_but_too_few_active_equities():
    payload = _valid_master_payload()
    from services.market_data import WATCHLIST
    watchlist = {ticker.upper() for ticker in WATCHLIST.values()}
    for key in list(payload):
        if key.upper() not in watchlist:
            payload[key]["tradeStatus"] = 0
    with pytest.raises(ValueError, match="too few active"):
        scanner._parse_fyers_json_master(json.dumps(payload).encode(),
            session_date="2026-12-08")
