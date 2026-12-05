from services import market_data


class EmptyQuoteClient:
    def quotes(self, payload):
        return {"s": "ok", "d": []}


def test_missing_fyers_symbol_has_measured_response_age(monkeypatch):
    monkeypatch.setattr(market_data, "get_fyers_client", lambda: EmptyQuoteClient())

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
                "bid":100.00,"ask":100.05,"lp":100.02,"volume":1000,"tt":now}}]}
    monkeypatch.setattr(market_data,"get_fyers_client",lambda:FakeFyers())
    quote=market_data.fetch_live_quotes(["RELIANCE"])[0]
    depth=market_data.fetch_live_depth("RELIANCE")
    merged=market_data.attach_market_depth(quote,depth)
    assert depth["bid_depth_qty"]==75
    assert depth["ask_depth_qty"]==60
    assert merged["depth_valid"] is True
    assert merged["entry_eligible"] is True

def test_fyers_depth_price_or_timestamp_mismatch_blocks_entry(monkeypatch):
    import time
    now=int(time.time())
    class FakeFyers:
        def depth(self,data):
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[{"price":99.95,"volume":50}],
                "ask":[{"price":100.05,"volume":40}],"ltt":now}}}
    monkeypatch.setattr(market_data,"get_fyers_client",lambda:FakeFyers())
    quote={"symbol":"RELIANCE","fyers_symbol":"NSE:RELIANCE-EQ","bid":100.0,"ask":100.05,
        "timestamp":now,"last_trade_timestamp":now,"entry_eligible":True,
        "entry_rejection_reasons":[]}
    merged=market_data.attach_market_depth(quote,market_data.fetch_live_depth("RELIANCE"))
    assert merged["entry_eligible"] is False
    assert "QUOTE_DEPTH_BEST_PRICE_MISMATCH" in merged["entry_rejection_reasons"]

def test_fyers_depth_rejects_fractional_or_stale_book_data(monkeypatch):
    import time
    now=int(time.time())
    class FakeFyers:
        def depth(self,data):
            return {"s":"ok","d":{"NSE:RELIANCE-EQ":{
                "bids":[{"price":100,"volume":10.5}],
                "ask":[{"price":100.05,"volume":20}],"ltt":now}}}
    monkeypatch.setattr(market_data,"get_fyers_client",lambda:FakeFyers())
    import pytest
    with pytest.raises(market_data.MarketDataUnavailable):
        market_data.fetch_live_depth("RELIANCE")
