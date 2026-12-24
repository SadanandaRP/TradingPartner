import time

from services import market_data, quote_snapshot_store


def test_fresh_socket_ltp_counts_for_breadth_without_bid_ask(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    now = time.time()
    monkeypatch.setattr(
        quote_snapshot_store,
        "read_quotes",
        lambda requested, max_age_seconds=15: {symbol: {
            "symbol": symbol,
            "ltp": 1322.7,
            "bid": None,
            "ask": None,
            "volume": 1000,
            "last_trade_timestamp": now,
            "received_at": now,
            "open": 1320.0,
            "high": 1330.0,
            "low": 1310.0,
            "previous_close": 1340.0,
            "source": "FYERS_DATA_SOCKET",
        }},
    )
    monkeypatch.setattr(
        market_data,
        "validate_quote",
        lambda **kwargs: {
            "quote_valid": False,
            "quote_fresh": True,
            "entry_eligible": False,
            "spread_pct": None,
            "last_trade_age_seconds": 0.1,
            "snapshot_age_seconds": 0.1,
            "quality_reasons": ["MISSING_OR_ZERO_BID", "MISSING_OR_ZERO_ASK"],
            "entry_rejection_reasons": ["SPREAD_UNAVAILABLE"],
        },
    )

    def forbidden_rest(*args, **kwargs):
        raise AssertionError("Fresh LTP must not trigger a REST quote/depth fallback")

    monkeypatch.setattr(market_data, "fetch_live_quotes", forbidden_rest)
    monkeypatch.setattr(market_data, "fetch_live_depth", forbidden_rest)

    rows = market_data.fetch_live_quotes_with_depth(
        [symbol], include_depth=False, allow_rest_fallback=False,
    )

    assert len(rows) == 1
    assert rows[0]["ltp"] == 1322.7
    assert rows[0]["breadth_valid"] is True
    assert rows[0]["breadth_fresh"] is True
    assert rows[0]["quote_fresh"] is True
    assert rows[0]["quote_valid"] is False
    assert rows[0]["entry_eligible"] is False
    assert rows[0]["depth_valid"] is False


def test_websocket_only_quote_mode_reports_missing_quote_without_rest(monkeypatch):
    symbol = "NSE:RELIANCE-EQ"
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda requested, max_age_seconds=15: {})

    def forbidden_rest(*args, **kwargs):
        raise AssertionError("WebSocket-only scanner quote mode must not dispatch REST.")

    monkeypatch.setattr(market_data, "fetch_live_quotes", forbidden_rest)
    monkeypatch.setattr(market_data, "fetch_live_depth", forbidden_rest)

    rows = market_data.fetch_live_quotes_with_depth(
        [symbol], include_depth=False, allow_rest_fallback=False,
    )

    assert len(rows) == 1
    assert rows[0]["source"] == "FYERS_SOCKET_QUOTE_UNAVAILABLE"
    assert rows[0]["quality_reasons"] == ["NO_FRESH_WEBSOCKET_QUOTE"]
    assert rows[0]["entry_eligible"] is False


def test_fresh_index_exchange_observation_counts_for_context_not_entry(monkeypatch):
    symbol = "NSE:NIFTY50-INDEX"
    now = time.time()
    monkeypatch.setattr(quote_snapshot_store, "read_quotes", lambda requested, max_age_seconds=15: {
        symbol: {
            "symbol": symbol, "ltp": 24000.0, "bid": None, "ask": None,
            "volume": 0, "last_trade_timestamp": None,
            "observation_timestamp": now, "exchange_feed_time": now,
            "received_at": now, "source": "FYERS_DATA_SOCKET",
        }
    })
    monkeypatch.setattr(market_data, "fetch_live_quotes", lambda *a, **k: (_ for _ in ()).throw(
        AssertionError("fresh index observation must not trigger REST fallback")))
    rows = market_data.fetch_live_quotes_with_depth(
        [symbol], include_depth=False, allow_rest_fallback=False,
    )
    assert rows[0]["ltp"] == 24000.0
    assert rows[0]["quote_fresh"] is True
    assert rows[0]["breadth_valid"] is True
    assert rows[0]["quote_valid"] is False
    assert rows[0]["entry_eligible"] is False
    assert rows[0]["last_trade_timestamp"] is None
    assert rows[0]["timestamp"] == now
