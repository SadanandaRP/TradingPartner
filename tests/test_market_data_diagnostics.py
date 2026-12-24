from services import market_data


class EmptyQuoteClient:
    def quotes(self, payload):
        return {"s": "ok", "d": []}


def test_missing_fyers_symbol_has_measured_response_age(monkeypatch):
    fake_client = EmptyQuoteClient()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))

    rows = market_data.fetch_live_quotes(["RELIANCE"])

    assert len(rows) == 1
    row = rows[0]
    assert row["quality_reasons"] == ["SYMBOL_MISSING_FROM_FYERS_RESPONSE"]
    assert row["snapshot_received_at"] is not None
    assert row["snapshot_age_seconds"] is not None
    assert 0 <= row["snapshot_age_seconds"] < 1
    assert row["quote_valid"] is False
    assert row["entry_eligible"] is False


def test_quote_age_uses_explicit_clock_for_deterministic_diagnostics():
    assert market_data.quote_age_seconds(1_000, now=1_002.5) == 2.5


def test_quote_age_preserves_sub_millisecond_precision():
    assert market_data.quote_age_seconds(1_000, now=1_000.0004) == 0.0004


def test_negative_market_volume_invalidates_quote_not_only_entry_eligibility():
    result=market_data.validate_quote(bid=100,ask=100.02,ltp=100.01,volume=-1,
        timestamp=1_000,now=1_000)
    assert result["quote_valid"] is False
    assert result["entry_eligible"] is False
    assert "INVALID_VOLUME" in result["quality_reasons"]

def test_fyers_depth_adapter_reads_real_five_level_book_and_matches_quote(monkeypatch):
    import time
    now=int(time.time())
    class FakeFyers:
        def depth(self,data):
            assert data=={"symbol":"NSE:RELIANCE-EQ","ohlcv_flag":"1"}
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[{"price":100.00,"volume":50},{"price":99.95,"volume":25}],
                "ask":[{"price":100.05,"volume":40},{"price":100.10,"volume":20}],
                "ltt":now}}}
        def quotes(self,payload):
            return {"s":"ok","d":[{"s":"ok","n":"NSE:RELIANCE-EQ","v":{
                "bid":100.00,"ask":100.05,"lp":100.02,"volume":1000,"tt":"1796428800"}}]}
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    quote=market_data.fetch_live_quotes(["RELIANCE"])[0]
    depth=market_data.fetch_live_depth("RELIANCE")
    merged=market_data.attach_market_depth(quote,depth)
    assert depth["bid_depth_qty"]==75
    assert depth["ask_depth_qty"]==60
    assert merged["depth_valid"] is True
    assert merged["entry_eligible"] is True
    assert merged["quote_valid"] is True
    assert merged["last_trade_timestamp"]==now

def test_fyers_depth_price_mismatch_is_diagnostic_and_depth_remains_authoritative(monkeypatch):
    import time
    now=int(time.time())
    class FakeFyers:
        def depth(self,data):
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[{"price":100.00,"volume":50}],
                "ask":[{"price":100.05,"volume":40}],"ltt":now}}}
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    # Keep this provider-response test independent of the preceding same-symbol
    # test; successful production depth snapshots are intentionally cached.
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ",None)
    quote={"symbol":"RELIANCE","fyers_symbol":"NSE:RELIANCE-EQ",
        "bid":100.01,"ask":100.05,"ltp":100.02,"volume":1000,
        "response_received_at":now,"snapshot_received_at":now,
        "timestamp":now,"last_trade_timestamp":now,"entry_eligible":True,
        "entry_rejection_reasons":[]}
    merged=market_data.attach_market_depth(quote,market_data.fetch_live_depth("RELIANCE"))
    assert merged["bid"]==100.0
    assert merged["ask"]==100.05
    assert merged["quote_depth_price_changed"] is True
    assert merged["diagnostic_reasons"]==["QUOTE_DEPTH_PRICE_CHANGED_BETWEEN_REQUESTS"]
    assert "QUOTE_DEPTH_PRICE_CHANGED_BETWEEN_REQUESTS" not in merged["entry_rejection_reasons"]
    assert merged["quote_valid"] is True
    assert merged["entry_eligible"] is True

def test_fyers_depth_rejects_fractional_or_stale_book_data(monkeypatch):
    import time
    now=int(time.time())
    class FakeFyers:
        def depth(self,data):
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[{"price":100,"volume":10.5}],
                "ask":[{"price":100.05,"volume":20}],"ltt":now}}}
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    # Do not let a prior valid same-symbol snapshot mask this malformed provider response.
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ",None)
    import pytest
    with pytest.raises(market_data.MarketDataUnavailable):
        market_data.fetch_live_depth("RELIANCE")

def test_active_bar_observation_uses_only_canonical_completed_candle_store(monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import services.portfolio_observations as observations

    ist = ZoneInfo("Asia/Kolkata")
    now = datetime(2026, 12, 7, 10, 2, tzinfo=ist)
    bar_start = int(datetime(2026, 12, 7, 10, 0, tzinfo=ist).timestamp())
    latest = bar_start - 300
    one_minute = [
        {"timestamp": latest + offset * 60, "complete": True,
         "source": "FYERS_SOCKET_1M",
         "store_ingest_source": "FYERS_SOCKET_CANDLE_BUILDER",
         "feed_generation": 7}
        for offset in range(5)
    ]
    five_minute = [{
        "timestamp": latest, "open": "100", "high": "101", "low": "99",
        "close": "100.5", "volume": "120", "complete": True,
        "source": "LOCAL_1M_AGGREGATION",
        "store_ingest_source": "FYERS_SOCKET_CANDLE_BUILDER",
        "feed_generation": 7, "constituent_count": 5,
        "expected_constituent_count": 5, "all_constituents_socket_observed": True,
        "volume_baseline_valid": True, "volume_integrity_invalidated": False,
    }]
    monkeypatch.setattr(observations, "read_bundle", lambda *args, **kwargs: {
        "store_status": "RUNNING", "store_worker_alive": True,
        "overflow_latched": False, "store_last_error": None,
        "store_queue_depth": 0, "active_feed_generation": 7,
        "5m": five_minute, "1m": one_minute,
    }, raising=False)
    from services import candle_store
    monkeypatch.setattr(candle_store, "read_bundle", lambda *args, **kwargs: {
        "store_status": "RUNNING", "store_worker_alive": True,
        "overflow_latched": False, "store_last_error": None,
        "store_queue_depth": 0, "active_feed_generation": 7,
        "5m": five_minute, "1m": one_minute,
    })

    result = observations.current_5m_bar_observation("RELIANCE", now=now)
    assert result["bar_start"] == bar_start
    assert result["volume"] == "120"
    assert result["source"] == "CANDLE_STORE_COMPLETED_5M"
    assert result["feed_generation"] == 7


def test_pairwise_correlations_require_aligned_daily_and_consecutive_15m_data(monkeypatch):
    from datetime import datetime,timedelta
    from zoneinfo import ZoneInfo
    import services.portfolio_observations as observations
    ist=ZoneInfo("Asia/Kolkata")
    today=datetime(2026,12,9,15,30,tzinfo=ist)
    daily_dates=[datetime(2026,10,1,tzinfo=ist).date()+timedelta(days=i) for i in range(60)]
    intraday=[]
    for day_offset in (0,1):
        start=datetime(2026,12,7+day_offset,9,15,tzinfo=ist)
        intraday.extend(int((start+timedelta(minutes=15*i)).timestamp()) for i in range(25))
    def history(symbol,resolution,days):
        multiplier=1 if symbol=="NSE:RELIANCE-EQ" else 2
        if resolution=="D":
            return [{"timestamp":int(datetime.combine(d,datetime.min.time(),tzinfo=ist).timestamp()),
                "close":str(multiplier*(100+i))} for i,d in enumerate(daily_dates)]
        return [{"timestamp":ts,"close":str(multiplier*(200+i))} for i,ts in enumerate(intraday)]
    monkeypatch.setattr(observations,"fetch_history",history)
    matrix=observations.build_pairwise_correlation_matrix(
        ["RELIANCE","TCS"],now=today)
    pair=matrix["NSE:RELIANCE-EQ"]["NSE:TCS-EQ"]
    assert float(pair["corr_60d"])>0.99
    assert float(pair["corr_15m"])>0.99


def test_quotes_api_tt_is_not_misclassified_as_last_trade_time(monkeypatch):
    class FakeFyers:
        def quotes(self, payload):
            return {"s":"ok","d":[{"s":"ok","n":"NSE:RELIANCE-EQ","v":{
                "bid":100.0,"ask":100.05,"lp":100.02,"volume":1000,
                # FYERS documents tt as today's time; it is not an LTT field.
                "tt":"1796428800"}}]}
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    row=market_data.fetch_live_quotes(["RELIANCE"])[0]
    assert row["provider_time"]=="1796428800"
    assert row["timestamp"] is None
    assert row["last_trade_timestamp"] is None
    assert row["quote_valid"] is False
    assert "MISSING_LAST_TRADE_TIMESTAMP" in row["quality_reasons"]


def test_depth_ltt_is_authoritative_for_quote_freshness(monkeypatch):
    import time
    now=int(time.time())
    class FakeFyers:
        def quotes(self,payload):
            return {"s":"ok","d":[{"s":"ok","n":"NSE:RELIANCE-EQ","v":{
                "bid":100.0,"ask":100.05,"lp":100.02,"volume":1000,
                "tt":"1796428800"}}]}
        def depth(self,data):
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[{"price":100.0,"volume":50}],
                "ask":[{"price":100.05,"volume":40}],
                "ltt":now-60}}}
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ",None)
    quote=market_data.fetch_live_quotes(["RELIANCE"])[0]
    # Structurally valid stale depth remains displayable, but LTT—not Quotes.tt—
    # controls freshness and therefore entry eligibility.
    depth=market_data.fetch_live_depth("RELIANCE")
    assert depth["depth_valid"] is True
    assert depth["last_trade_fresh"] is False
    assert depth["depth_timestamp_status"]=="STALE"
    enriched=market_data.attach_market_depth(quote,depth)
    assert enriched["last_trade_timestamp"]==now-60
    assert enriched["quote_valid"] is False
    assert enriched["entry_eligible"] is False
    assert quote["last_trade_timestamp"] is None


def test_quote_batch_depth_enrichment_verifies_freshness_without_using_tt(monkeypatch):
    import time
    now=int(time.time())
    class FakeFyers:
        def quotes(self,payload):
            return {"s":"ok","d":[{"s":"ok","n":"NSE:RELIANCE-EQ","v":{
                "bid":100.0,"ask":100.05,"lp":100.02,"volume":1000,
                "tt":"1796428800"}}]}
        def depth(self,data):
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[{"price":100.0,"volume":50}],
                "ask":[{"price":100.05,"volume":40}],"ltt":now}}}
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, *args, **kwargs: getattr(fake_client, method)(kwargs.get('data', args[0] if args else None)))
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ",None)
    rows=market_data.fetch_live_quotes_with_depth(["RELIANCE"])
    assert rows[0]["quote_valid"] is True
    assert rows[0]["entry_eligible"] is True
    assert rows[0]["last_trade_timestamp"]==now


def test_quality_report_separates_ltp_snapshot_from_depth_validation():
    rows = [
        {
            "symbol": "RELIANCE", "fyers_symbol": "NSE:RELIANCE-EQ",
            "ltp": 100.0, "bid": None, "ask": 100.0,
            "quote_valid": False, "entry_eligible": False,
            "depth_valid": False, "depth_fresh": False,
            "depth_status": "UNAVAILABLE",
            "quality_reasons": ["MISSING_OR_ZERO_BID"],
            "entry_rejection_reasons": ["MISSING_OR_ZERO_BID"],
        },
        {
            "symbol": "HDFCBANK", "fyers_symbol": "NSE:HDFCBANK-EQ",
            "ltp": 200.0, "bid": 199.9, "ask": 200.0,
            "quote_valid": False, "entry_eligible": False,
            "depth_valid": False, "depth_fresh": False,
            "depth_status": "NOT_CHECKED",
            "quality_reasons": ["MISSING_LAST_TRADE_TIMESTAMP"],
            "entry_rejection_reasons": ["FYERS_DEPTH_NOT_CHECKED_ON_DASHBOARD"],
        },
    ]
    report = market_data.quality_report(rows, expected_symbols=["RELIANCE", "HDFCBANK"])
    assert report["quote_snapshot_rows_with_ltp"] == 2
    assert report["quotes_api_two_sided_rows"] == 1
    assert report["depth_valid_symbols"] == 0
    assert report["depth_fresh_symbols"] == 0
    assert report["depth_pending_symbols"] == 1
    assert report["depth_unavailable_symbols"] == 1
    assert report["valid_two_sided_quotes"] == 0
    assert report["entry_eligible_symbols"] == 0
    assert report["status"] == "DEGRADED"



def test_forced_exit_depth_refresh_bypasses_success_cache(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    calls = []
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE[symbol] = (
            market_data.time.monotonic(), {"bid": "99.00", "depth_valid": True}, None
        )

    def fresh_depth(requested):
        calls.append(requested)
        return {"bid": "100.00", "depth_valid": True}

    monkeypatch.setattr(market_data, "_fetch_live_depth_uncached", fresh_depth)
    result = market_data.fetch_live_depth("RELIANCE", force_refresh=True)
    assert calls == [symbol]
    assert result["bid"] == "100.00"
