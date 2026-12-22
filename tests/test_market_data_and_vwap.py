from datetime import datetime,timezone
from services.strategy_engine import vwap
from services.market_data import quote_is_fresh
from services.scanner import rank_candidates

def test_vwap_resets_for_new_ist_session():
    day1=int(datetime(2026,12,1,4,0,tzinfo=timezone.utc).timestamp())
    day2=int(datetime(2026,12,2,4,0,tzinfo=timezone.utc).timestamp())
    rows=[
      {"timestamp":day1,"high":"110","low":"90","close":"100","volume":"10"},
      {"timestamp":day2,"high":"220","low":"180","close":"200","volume":"10"},
    ]
    result=vwap(rows)
    assert result[0]==100
    assert result[1]==200

def test_quote_freshness_rejects_missing_or_old_timestamp():
    assert not quote_is_fresh(None)
    assert not quote_is_fresh(1)

def test_scanner_applies_sector_cap_after_global_ranking():
    rows=[{"symbol":f"B{i}","sector":"BANKS","liquidity_score":str(100-i),"adr_score":"50","tod_rvol":"2","spread_pct":".01"} for i in range(7)]
    selected=rank_candidates(rows,sector_cap=5,limit=25)
    assert len(selected)==5
    assert selected[0]["symbol"]=="B0"


from services.market_data import validate_quote

def test_quote_validation_accepts_fresh_two_sided_tight_spread():
    now = 1796428800
    result = validate_quote(bid=100, ask=100.05, ltp=100.02, volume=10000,
                            timestamp=now, now=now)
    assert result["quote_valid"] is True
    assert result["entry_eligible"] is True
    assert result["quality_reasons"] == []

def test_wide_observed_spread_is_a_cost_input_not_a_hard_entry_gate():
    now = 1796428800
    result = validate_quote(bid=100, ask=101, ltp=100.5, volume=10000,
                            timestamp=now, now=now)
    assert result["quote_valid"] is True
    assert result["entry_eligible"] is True
    assert result["spread_pct"] > 0.08
    assert "SPREAD_ABOVE_ENTRY_LIMIT" not in result["entry_rejection_reasons"]

def test_quote_validation_rejects_stale_missing_and_crossed_quotes():
    now = 1796428800
    stale = validate_quote(bid=100, ask=100.02, ltp=100.01, volume=1000,
                           timestamp=now-16, now=now)
    assert stale["quote_valid"] is False
    assert "STALE_QUOTE" in stale["quality_reasons"]
    missing = validate_quote(bid=0, ask=100.02, ltp=100.01, volume=1000,
                             timestamp=now, now=now)
    assert "MISSING_OR_ZERO_BID" in missing["quality_reasons"]
    crossed = validate_quote(bid=100.1, ask=100, ltp=100.05, volume=1000,
                             timestamp=now, now=now)
    assert "CROSSED_MARKET" in crossed["quality_reasons"]
    assert crossed["entry_eligible"] is False

def test_quote_validation_handles_epoch_milliseconds():
    now = 1796428800
    result = validate_quote(bid=100, ask=100.02, ltp=100.01, volume=1000,
                            timestamp=now*1000, now=now)
    assert result["quote_fresh"] is True


def test_quote_snapshot_freshness_is_separate_from_last_trade_age():
    now = 1796428800
    result = validate_quote(bid=100, ask=100.02, ltp=100.01, volume=1000,
                            timestamp=now-4*60*60, received_at=now-1, now=now)
    assert result["quote_valid"] is False
    assert result["quote_fresh"] is False
    assert result["quote_age_seconds"] == 4*60*60
    assert result["snapshot_age_seconds"] == 1
    assert result["last_trade_age_seconds"] == 4*60*60


def test_stale_quote_snapshot_is_rejected_even_if_last_trade_timestamp_is_recent():
    now = 1796428800
    result = validate_quote(bid=100, ask=100.02, ltp=100.01, volume=1000,
                            timestamp=now, received_at=now-16, now=now)
    assert result["quote_valid"] is False
    assert "STALE_RESPONSE_SNAPSHOT" in result["quality_reasons"]


def test_old_last_trade_does_not_fake_fresh_entry_eligibility():
    now = 1796428800
    result = validate_quote(bid=100, ask=100.02, ltp=100.01, volume=1000,
                            timestamp=now-4*60*60, received_at=now-1, now=now)
    assert result["quote_valid"] is False
    assert result["quote_fresh"] is False
    assert result["entry_eligible"] is False
    assert "STALE_QUOTE" in result["quality_reasons"]
    assert "STALE_LAST_TRADE" in result["entry_rejection_reasons"]


def test_fetch_live_quotes_preserves_response_snapshot_age(monkeypatch):
    import services.market_data as market_data

    now = int(datetime.now(timezone.utc).timestamp())

    class FakeFyers:
        def quotes(self, payload):
            return {"s": "ok", "d": [{"s": "ok", "n": "NSE:RELIANCE-EQ", "v": {
                "bid": 100, "ask": 100.02, "lp": 100.01, "volume": 1000, "tt": now
            }}]}

    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    rows = market_data.fetch_live_quotes(["RELIANCE"])
    assert rows[0]["snapshot_age_seconds"] is not None
    report = market_data.quality_report(rows, expected_symbols=["RELIANCE"])
    assert report["per_symbol"][0]["snapshot_age_seconds"] is not None


def test_attach_market_depth_fills_missing_quote_sides_from_real_l2(monkeypatch):
    import services.market_data as market_data

    now = int(datetime.now(timezone.utc).timestamp())
    quote = {
        "symbol": "RELIANCE", "fyers_symbol": "NSE:RELIANCE-EQ",
        "bid": None, "ask": 100.05, "ltp": 100.02, "volume": 12000,
        "response_received_at": now, "snapshot_received_at": now,
    }
    depth = {
        "fyers_symbol": "NSE:RELIANCE-EQ", "bid": "100.00", "ask": "100.04",
        "last_trade_timestamp": now, "snapshot_received_at": now,
        "bid_depth_qty": 500, "ask_depth_qty": 600,
        "bid_top_qty": 100, "ask_top_qty": 120,
        "depth_valid": True, "source": "FYERS_DEPTH",
    }
    result = market_data.attach_market_depth(quote, depth)
    assert result["bid"] == 100.0
    assert result["ask"] == 100.04
    assert result["last_trade_timestamp"] == now
    assert result["quote_valid"] is True
    assert result["depth_source"] == "FYERS_DEPTH"
    assert result["spread_pct"] is not None


def test_depth_prices_remain_authoritative_when_quotes_change_between_requests():
    import services.market_data as market_data

    now = int(datetime.now(timezone.utc).timestamp())
    quote = {
        "symbol": "RELIANCE", "fyers_symbol": "NSE:RELIANCE-EQ",
        "bid": 99.99, "ask": 100.05, "ltp": 100.02, "volume": 12000,
        "response_received_at": now, "snapshot_received_at": now,
    }
    depth = {
        "fyers_symbol": "NSE:RELIANCE-EQ", "bid": "100.00", "ask": "100.04",
        "last_trade_timestamp": now, "snapshot_received_at": now,
        "bid_depth_qty": 500, "ask_depth_qty": 600,
        "bid_top_qty": 100, "ask_top_qty": 120, "depth_valid": True,
    }
    result = market_data.attach_market_depth(quote, depth)
    assert result["bid"] == 100.0 and result["ask"] == 100.04
    assert result["quote_depth_price_changed"] is True
    assert result["diagnostic_reasons"] == ["QUOTE_DEPTH_PRICE_CHANGED_BETWEEN_REQUESTS"]
    assert "QUOTE_DEPTH_PRICE_CHANGED_BETWEEN_REQUESTS" not in result["entry_rejection_reasons"]
    assert result["quote_valid"] is True
    assert result["entry_eligible"] is True


def test_fetch_live_quotes_with_depth_does_not_skip_one_sided_quote(monkeypatch):
    import services.market_data as market_data

    now = int(datetime.now(timezone.utc).timestamp())
    quote = {
        "symbol": "RELIANCE", "fyers_symbol": "NSE:RELIANCE-EQ",
        "bid": None, "ask": 100.04, "ltp": 100.02, "volume": 12000,
        "response_received_at": now, "snapshot_received_at": now,
        "entry_rejection_reasons": ["MISSING_OR_ZERO_BID"],
        "quality_reasons": ["MISSING_OR_ZERO_BID"],
    }
    depth = {
        "fyers_symbol": "NSE:RELIANCE-EQ", "bid": "100.00", "ask": "100.04",
        "last_trade_timestamp": now, "snapshot_received_at": now,
        "bid_depth_qty": 500, "ask_depth_qty": 600,
        "bid_top_qty": 100, "ask_top_qty": 120, "depth_valid": True,
    }
    calls = []
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda symbols=None: [quote])
    monkeypatch.setattr(market_data, "fetch_live_depth", lambda symbol: calls.append(symbol) or depth)
    rows = market_data.fetch_live_quotes_with_depth(["RELIANCE"])
    assert calls == ["NSE:RELIANCE-EQ"]
    assert rows[0]["bid"] == 100.0
    assert rows[0]["quote_valid"] is True


def test_stale_depth_is_displayable_but_never_entry_eligible(monkeypatch):
    import services.market_data as market_data

    now = int(datetime.now(timezone.utc).timestamp())
    stale_ltt = now - 3600
    class FakeFyers:
        def depth(self, data):
            return {"s": "ok", "d": {data["symbol"]: {
                "bids": [{"price": 100.00, "volume": 500, "ord": 5}],
                "ask": [{"price": 100.05, "volume": 600, "ord": 4}],
                "ltt": stale_ltt, "ltp": 100.02, "v": 12000,
            }}, "message": ""}

    # This test must exercise its fake provider response, not a cached result
    # left by another test. Preserve production cache behaviour; isolate only
    # this test's RELIANCE cache entry.
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop(market_data.canonical_symbol("RELIANCE"), None)

    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    depth = market_data.fetch_live_depth("RELIANCE")
    assert depth["depth_valid"] is True
    assert depth["depth_fresh"] is False
    assert depth["depth_timestamp_status"] == "STALE"
    quote = {
        "symbol": "RELIANCE", "fyers_symbol": "NSE:RELIANCE-EQ",
        "bid": None, "ask": None, "ltp": None, "volume": 0,
        "response_received_at": now, "snapshot_received_at": now,
    }
    result = market_data.attach_market_depth(quote, depth)
    assert result["bid"] == 100.0
    assert result["ask"] == 100.05
    assert result["spread_pct"] is not None
    assert result["quote_valid"] is False
    assert result["entry_eligible"] is False
    assert "STALE_QUOTE" in result["quality_reasons"]
    assert result["depth_timestamp_status"] == "STALE"


def test_fyers_depth_ignores_empty_zero_quantity_book_slots(monkeypatch):
    import time
    import services.market_data as market_data
    # Isolate this provider-response test from the preceding same-symbol depth
    # test; the production cache intentionally reuses valid snapshots for 35s.
    monkeypatch.setattr(market_data, "_DEPTH_CACHE", {})
    now=int(time.time())
    class FakeFyers:
        def depth(self,data):
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[
                    {"price":100.00,"volume":50,"ord":2},
                    {"price":0,"volume":0,"ord":0},
                    {"price":99.95,"volume":20,"ord":1},
                ],
                "ask":[
                    {"price":100.05,"volume":40,"ord":2},
                    {"price":0,"volume":0,"ord":0},
                ],
                "ltt":now,"ltp":100.02,"v":1000}}}
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    depth=market_data.fetch_live_depth("RELIANCE")
    assert depth["depth_valid"] is True
    assert depth["bid"]=="100.00"
    assert depth["ask"]=="100.05"
    assert depth["bid_depth_qty"]==70
    assert depth["ask_depth_qty"]==40
    assert depth["volume"]==1000


def test_fyers_depth_uses_centralized_rest_scheduler_budget(monkeypatch):
    import services.market_data as module
    calls = []
    class FakeFyers:
        def depth(self, data):
            now = int(datetime.now(timezone.utc).timestamp())
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[{"price":100.00,"volume":50}],
                "ask":[{"price":100.05,"volume":60}],
                "ltt":now,"ltp":100.02,"v":1000,
            }}}
    fake = FakeFyers()
    def fake_rest(method, *args, **kwargs):
        calls.append(kwargs.get("rate_limit_wait_seconds"))
        return getattr(fake, method)(kwargs.get("data", args[0] if args else None))
    monkeypatch.setattr(module, "run_fyers_rest_call", fake_rest)
    monkeypatch.setattr(module, "_DEPTH_CACHE", {})
    result = module._fetch_live_depth_uncached("RELIANCE")
    assert result["depth_valid"] is True
    # The shared FYERS REST scheduler applies its default wait budget centrally.
    assert calls == [None]


def test_fyers_depth_cache_reuses_success_without_refreshing_snapshot_time(monkeypatch):
    import services.market_data as market_data
    calls = []
    payload = {"fyers_symbol": "NSE:RELIANCE-EQ", "bid": "100", "ask": "100.05",
               "snapshot_received_at": 123, "depth_valid": True}
    monkeypatch.setattr(market_data, "_fetch_live_depth_uncached",
                        lambda symbol: calls.append(symbol) or payload)
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ", None)
    first = market_data.fetch_live_depth("RELIANCE")
    second = market_data.fetch_live_depth("RELIANCE")
    assert calls == ["NSE:RELIANCE-EQ"]
    assert first["snapshot_received_at"] == second["snapshot_received_at"] == 123


def test_fyers_depth_rate_limit_error_is_cached(monkeypatch):
    import services.market_data as market_data
    calls = []
    def fail(symbol):
        calls.append(symbol)
        raise market_data.MarketDataUnavailable(
            "FYERS depth API rejected NSE:RELIANCE-EQ: status='error', code=-360, message=rate limit")
    monkeypatch.setattr(market_data, "_fetch_live_depth_uncached", fail)
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ", None)
    for _ in range(2):
        try:
            market_data.fetch_live_depth("RELIANCE")
        except market_data.MarketDataUnavailable:
            pass
        else:
            raise AssertionError("Expected rate-limit error")
    assert calls == ["NSE:RELIANCE-EQ"]
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ", None)
