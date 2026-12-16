"""End-to-end mocked FYERS quote + depth adapter tests.

All provider calls are mocked. These tests never use credentials or place orders.
"""
import time

from services import market_data


class FakeFyers:
    def quotes(self, payload):
        assert payload == {"symbols": "NSE:RELIANCE-EQ"}
        return {
            "s": "ok",
            "d": [{
                "s": "ok",
                "n": "NSE:RELIANCE-EQ",
                "v": {
                    "bid": 100.00,
                    "ask": 100.05,
                    "lp": 100.02,
                    "volume": 12000,
                    # FYERS tt is not an authoritative last-trade timestamp.
                    "tt": str(int(time.time())),
                },
            }],
        }

    def depth(self, data):
        assert data == {"symbol": "NSE:RELIANCE-EQ", "ohlcv_flag": "1"}
        now = int(time.time())
        return {
            "s": "ok",
            "d": {
                "NSE:RELIANCE-EQ": {
                    "bids": [{"price": 100.00, "volume": 50}],
                    "ask": [{"price": 100.05, "volume": 60}],
                    "ltt": now,
                    "ltp": 100.02,
                    "vol_traded_today": 12000,
                }
            },
        }


def test_quotes_and_matching_fresh_depth_produce_entry_eligible_snapshot(monkeypatch):
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(market_data, "_wait_for_depth_rate_slot", lambda: None)
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ", None)

    rows = market_data.fetch_live_quotes_with_depth(["RELIANCE"])

    assert len(rows) == 1
    snapshot = rows[0]
    assert snapshot["source"] == "FYERS"
    assert snapshot["depth_source"] == "FYERS_DEPTH"
    assert snapshot["depth_valid"] is True
    assert snapshot["quote_valid"] is True
    assert snapshot["entry_eligible"] is True
    assert snapshot["bid_top_qty"] == 50
    assert snapshot["ask_top_qty"] == 60
    assert snapshot["timestamp"] == snapshot["last_trade_timestamp"]


def test_depth_failure_keeps_quote_blocked_for_new_entry(monkeypatch):
    class QuotesOnly:
        def quotes(self, payload):
            return {
                "s": "ok",
                "d": [{
                    "s": "ok", "n": "NSE:RELIANCE-EQ",
                    "v": {"bid": 100, "ask": 100.05, "lp": 100.02, "volume": 1000},
                }],
            }

        def depth(self, data):
            return {"s": "error", "message": "simulated depth outage"}

    fake_client = QuotesOnly()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(market_data, "_wait_for_depth_rate_slot", lambda: None)
    with market_data._DEPTH_CACHE_LOCK:
        market_data._DEPTH_CACHE.pop("NSE:RELIANCE-EQ", None)

    snapshot = market_data.fetch_live_quotes_with_depth(["RELIANCE"])[0]

    assert snapshot["quote_valid"] is False
    assert snapshot["depth_valid"] is False
    assert snapshot["entry_eligible"] is False
    assert "FYERS_DEPTH_VALIDATION_FAILED" in snapshot["entry_rejection_reasons"]


def test_quotes_api_rejection_reports_safe_provider_diagnostics(monkeypatch):
    class RejectedQuotes:
        def quotes(self, payload):
            return {
                "s": "error",
                "code": -16,
                "message": "Market data permission denied",
            }

    fake_client = RejectedQuotes()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))

    try:
        market_data.fetch_live_quotes(["RELIANCE"])
    except market_data.MarketDataUnavailable as exc:
        message = str(exc)
    else:
        raise AssertionError("Expected FYERS quote rejection to fail closed")

    assert "status='error'" in message
    assert "code=-16" in message
    assert "Market data permission denied" in message
    assert "access_token" not in message.lower()


def test_depth_rest_request_records_success_outcome(monkeypatch):
    from services import fyers_rest_telemetry as telemetry
    events = []
    fake_client = FakeFyers()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(market_data, "_wait_for_depth_rate_slot", lambda: None)
    monkeypatch.setattr(telemetry, "record_request", lambda category: events.append(("request", category)) or 41)
    monkeypatch.setattr(telemetry, "record_outcome", lambda request_id, outcome: events.append((request_id, outcome)))
    result = market_data._fetch_live_depth_uncached("RELIANCE")
    assert result["depth_valid"] is True
    assert events == [("request", "depth"), (41, "SUCCESS")]


def test_depth_rest_request_records_provider_error_outcome(monkeypatch):
    from services import fyers_rest_telemetry as telemetry
    events = []
    class RejectedDepth:
        def depth(self, data):
            return {"s": "error", "code": -360, "message": "daily API quota exceeded"}
    fake_client = RejectedDepth()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(market_data, "_wait_for_depth_rate_slot", lambda: None)
    monkeypatch.setattr(market_data, "record_fyers_rate_limit", lambda response: None)
    monkeypatch.setattr(telemetry, "record_request", lambda category: events.append(("request", category)) or 42)
    monkeypatch.setattr(telemetry, "record_outcome", lambda request_id, outcome: events.append((request_id, outcome)))
    try:
        market_data._fetch_live_depth_uncached("RELIANCE")
    except market_data.MarketDataUnavailable:
        pass
    else:
        raise AssertionError("Expected provider depth rejection")
    assert events == [("request", "depth"), (42, "RATE_LIMITED")]
