"""Additional mocked acceptance tests for live-market validation boundaries.

These tests exercise socket lifecycle, the configured subscription universe,
history recovery, REST quota guards and the automatic paper scanner. They never
authenticate with FYERS or contact a broker.
"""
from __future__ import annotations

import sys
import types
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from services import fyers_data_socket as stream
from services import market_data

IST = ZoneInfo("Asia/Kolkata")


@pytest.fixture(autouse=True)
def reset_socket_state():
    stream._recovery_cancel.clear()
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
        stream._state.update(
            status="STOPPED",
            connected=False,
            recovery_required=False,
            reconnect_gap_detected=False,
            last_error=None,
            messages_received=0,
            symbols_seen=0,
        )
    yield
    stream._recovery_cancel.set()
    with stream._LOCK:
        stream._quotes.clear()
        stream._candles.clear()
        stream._last_day_volume.clear()
        stream._last_volume_date.clear()
        stream._last_trade_timestamp.clear()
        stream._state.update(
            status="STOPPED",
            connected=False,
            recovery_required=False,
            reconnect_gap_detected=False,
            last_error=None,
            messages_received=0,
            symbols_seen=0,
        )


def test_configured_socket_universe_is_the_complete_nifty_50_plus_two_indices():
    expected = set(market_data.WATCHLIST.values()) | {
        "NSE:NIFTY50-INDEX",
        "NSE:INDIAVIX-INDEX",
    }
    expected_equities = {
        "RELIANCE",
        "HDFCBANK",
        "BHARTIARTL",
        "ICICIBANK",
        "SBIN",
        "TCS",
        "BAJFINANCE",
        "LT",
        "HINDUNILVR",
        "KOTAKBANK",
        "INFY",
        "SUNPHARMA",
        "AXISBANK",
        "ADANIPORTS",
        "MARUTI",
        "TITAN",
        "M&M",
        "HCLTECH",
        "ETERNAL",
        "ITC",
        "ULTRACEMCO",
        "ADANIENT",
        "JSWSTEEL",
        "BEL",
        "NTPC",
        "BAJAJFINSV",
        "BAJAJ-AUTO",
        "ONGC",
        "NESTLEIND",
        "ASIANPAINT",
        "POWERGRID",
        "COALINDIA",
        "EICHERMOT",
        "INDIGO",
        "GRASIM",
        "SHRIRAMFIN",
        "HINDALCO",
        "TATASTEEL",
        "TECHM",
        "SBILIFE",
        "TRENT",
        "BSE",
        "JIOFIN",
        "APOLLOHOSP",
        "HDFCLIFE",
        "CIPLA",
        "DRREDDY",
        "TATACONSUM",
        "MAXHEALTH",
        "TMPV",
    }
    assert len(market_data.WATCHLIST) == 50
    assert set(market_data.WATCHLIST) == expected_equities
    assert len(stream._SYMBOLS) == 52
    assert len(set(stream._SYMBOLS)) == 52
    assert set(stream._SYMBOLS) == expected
    assert len(stream._SYMBOLS) <= 100  # FYERS Standard Data Socket capacity.


def test_socket_start_subscribes_once_to_all_symbols_using_symbol_updates(monkeypatch):
    created = {}
    token = "test-token-never-logged"

    class FakeSocket:
        def __init__(self, **kwargs):
            created["kwargs"] = kwargs
            created["subscriptions"] = []
            created["connect_calls"] = 0
            created["keep_running_calls"] = 0
            created["closed"] = False

        def subscribe(self, *, symbols, data_type):
            created["subscriptions"].append((list(symbols), data_type))

        def connect(self):
            created["connect_calls"] += 1
            self.kwargs["on_connect"]()

        @property
        def kwargs(self):
            return created["kwargs"]

        def keep_running(self):
            created["keep_running_calls"] += 1

        def close_connection(self):
            created["closed"] = True

    class ImmediateThread:
        def __init__(self, *, target, args=(), kwargs=None, **thread_kwargs):
            self.target = target
            self.args = args
            self.kwargs = kwargs or {}
            self.started = False

        def start(self):
            self.started = True
            self.target(*self.args, **self.kwargs)

        def is_alive(self):
            return self.started

        def join(self, timeout=None):
            return None

    # The lifecycle test exercises only the SDK socket thread. Real queue
    # workers are covered by their dedicated pipeline tests; running them
    # synchronously here would block this deterministic fake-thread harness.
    monkeypatch.setattr(stream, "_ensure_pipeline_workers", lambda: None)
    monkeypatch.setattr(stream.threading, "Thread", ImmediateThread)
    monkeypatch.setattr(
        "services.fyers_connection.get_fyers_socket_access_token",
        lambda: token,
    )
    monkeypatch.setattr(stream, "_recover_history_after_connect", lambda: None)

    sdk = types.ModuleType("fyers_apiv3")
    websocket = types.ModuleType("fyers_apiv3.FyersWebsocket")
    websocket.data_ws = types.SimpleNamespace(FyersDataSocket=FakeSocket)
    sdk.FyersWebsocket = websocket
    monkeypatch.setitem(sys.modules, "fyers_apiv3", sdk)
    monkeypatch.setitem(sys.modules, "fyers_apiv3.FyersWebsocket", websocket)

    result = stream.start_fyers_data_socket()

    assert created["kwargs"]["access_token"] == token
    assert created["kwargs"]["reconnect"] is True
    assert created["kwargs"]["reconnect_retry"] == 10
    assert created["kwargs"]["litemode"] is False
    assert created["connect_calls"] == 1
    assert created["keep_running_calls"] == 1
    assert created["subscriptions"] == [
        (list(stream._SYMBOLS), "SymbolUpdate"),
        (list(market_data.WATCHLIST.values()), "DepthUpdate"),
    ]
    assert result["symbols_expected"] == 52
    assert result["live_orders_enabled"] is False
    assert result["entry_authorized"] is False


def test_socket_close_marks_transport_untrusted_but_sdk_error_is_diagnostic():
    stream._state.update(connected=True, status="CONNECTED", recovery_required=False)
    stream._on_close({"message": "closed"})
    state = stream.snapshot()
    assert state["status"] == "DISCONNECTED"
    assert state["connected"] is False
    assert state["reconnect_gap_detected"] is True
    assert state["recovery_required"] is True

    # A provider SDK error can be subscription-level while the transport stays
    # open. Only the close/worker-exit path marks the feed disconnected.
    stream._socket_diagnostics["last_disconnect_at"] = None
    stream._socket_diagnostics["last_feed_gap_at"] = None
    stream._state.update(
        connected=True, status="CONNECTED", recovery_required=False,
        reconnect_gap_detected=False,
    )
    stream._on_error(RuntimeError("provider error"))
    state = stream.snapshot()
    assert state["status"] == "CONNECTED"
    assert state["connected"] is True
    assert state["reconnect_gap_detected"] is False
    assert state["recovery_required"] is False
    assert state["last_error"] == "FYERS_SDK_ERROR_RuntimeError"
def test_socket_recovery_does_not_fan_out_historical_rest_requests(monkeypatch):
    now = datetime.now(IST).replace(hour=10, minute=0, second=0, microsecond=0)
    monkeypatch.setattr(stream.time, "time", lambda: now.timestamp())
    calls = []
    monkeypatch.setattr(
        "services.fyers_history.fetch_history",
        lambda *args, **kwargs: calls.append((args, kwargs)) or [],
    )
    stream._state.update(
        connected=True,
        status="BOOTSTRAPPING",
        recovery_required=True,
    )

    stream._recover_history_after_connect()

    assert calls == []
    assert stream._state["status"] == "CONNECTED"
    assert stream._state["connected"] is True
    assert stream._state["recovery_required"] is False
    assert stream._state["socket_recovery_completed_at"]


def test_socket_transport_recovery_is_independent_of_history_rest_availability(monkeypatch):
    calls = []
    monkeypatch.setattr(
        "services.fyers_history.fetch_history",
        lambda *args, **kwargs: calls.append((args, kwargs))
            or (_ for _ in ()).throw(TimeoutError("private detail")),
    )
    stream._state.update(
        connected=True,
        status="BOOTSTRAPPING",
        recovery_required=True,
    )

    stream._recover_history_after_connect()

    state = stream.snapshot()
    assert calls == []
    assert state["connected"] is True
    assert state["status"] == "CONNECTED"
    assert state["recovery_required"] is False
    assert state["last_error"] is None


def test_cancelled_history_backfill_makes_no_provider_requests(monkeypatch):
    calls = []
    monkeypatch.setattr(stream, "_SYMBOLS", ("NSE:RELIANCE-EQ",))
    monkeypatch.setattr(
        "services.fyers_history.fetch_history",
        lambda *args, **kwargs: calls.append((args, kwargs)) or [],
    )
    stream._recovery_cancel.set()
    stream._state.update(connected=True, status="BOOTSTRAPPING", recovery_required=True)

    stream._recover_history_after_connect()

    assert calls == []
    assert stream._state["recovery_required"] is True


def test_daily_quota_error_pauses_rest_until_next_ist_day(monkeypatch):
    with market_data._REST_COOLDOWN_LOCK:
        market_data._REST_COOLDOWN_UNTIL = 0.0

    market_data.record_fyers_rate_limit({
        "s": "error",
        "code": -360,
        "message": "Standard plan limit of 5,000 requests/day reached",
    })

    with market_data._REST_COOLDOWN_LOCK:
        cooldown_until = market_data._REST_COOLDOWN_UNTIL
    assert cooldown_until > market_data.time.time()
    with pytest.raises(market_data.MarketDataUnavailable, match="paused"):
        market_data.assert_fyers_rest_available()

    with market_data._REST_COOLDOWN_LOCK:
        market_data._REST_COOLDOWN_UNTIL = 0.0


def test_rest_quote_api_rejects_more_than_50_symbols_before_network_call(monkeypatch):
    calls = []
    fake_client = object()
    monkeypatch.setattr(market_data, "run_fyers_rest_call", lambda method, payload: getattr(fake_client, method)(payload))
    monkeypatch.setattr(market_data, "_wait_for_depth_rate_slot", lambda: calls.append("rate-slot"))
    symbols = [f"TEST{i}" for i in range(51)]

    with pytest.raises(ValueError, match="maximum of 50 symbols"):
        market_data.fetch_live_quotes(symbols)

    assert calls == []


def test_auto_scanner_invokes_governed_paper_strategy_for_full_watchlist(monkeypatch):
    from services import research_scanner_worker as worker

    captured = {}
    scan_result = {
        "status": "RESEARCH_ONLY",
        "signals": [{"symbol": "RELIANCE", "status": "SIGNAL"}],
        "market_regime": {"regime": "TEST_REGIME"},
        "universe_ranked": 7,
        "universe_requested": 50,
    }
    execution_result = {
        "status": "PAPER_RUN_COMPLETE",
        "scan": scan_result,
        "opened": [{"symbol": "RELIANCE"}],
        "rejected": [{"symbol": "INFY", "reason": "DEPTH_REQUIRED"}],
        "live_orders_enabled": False,
    }

    def fake_run(symbols):
        captured["symbols"] = symbols
        return execution_result

    monkeypatch.setattr("routers.strategy.run_paper_strategy", fake_run)
    from services import fyers_data_socket
    expected_feed = list(market_data.WATCHLIST.values()) + [
        "NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"
    ]
    symbol_health = {}
    for symbol in expected_feed:
        frames = {
            "5m": {
                "completed_candles": 20, "latest_completed_age_seconds": 30,
                "all_constituents_socket_observed": True,
            },
        }
        if not symbol.endswith("-INDEX"):
            frames["5m"]["latest_volume_baseline_valid"] = True
        if not symbol.endswith("INDIAVIX-INDEX"):
            frames["15m"] = {
                "completed_candles": 8, "latest_completed_age_seconds": 300,
                "all_constituents_socket_observed": True,
            }
            if not symbol.endswith("-INDEX"):
                frames["15m"]["latest_volume_baseline_valid"] = True
        health = {
            "quote_fresh": True, "quote_age_seconds": 1, "candles": frames,
        }
        # Equities require a fresh last-trade timestamp; indices are exempt.
        if not symbol.endswith("-INDEX"):
            health.update(last_trade_fresh=True, last_trade_age_seconds=1)
        symbol_health[symbol] = health
    monkeypatch.setattr(fyers_data_socket, "snapshot", lambda: {
        "connected": True, "recovery_required": False,
        "message_queue_diagnostics": {"last_queue_age_ms": 1.0, "oldest_pending_age_ms": 0.0, "pending": 0, "overflow_latched": False},
        "symbol_health": symbol_health,
    })
    audit_events = []
    monkeypatch.setattr("core.journal.append_event", lambda event, payload: audit_events.append((event, payload)))
    monkeypatch.setattr(
        "routers.strategy._persist_research_scan_decisions",
        lambda result: (_ for _ in ()).throw(AssertionError("paper cycle must not write duplicate research-only decisions")),
    )
    worker._run_scan()
    state = worker.snapshot()

    assert captured["symbols"] == ",".join(market_data.WATCHLIST.keys())
    assert state["mode"] == "AUTOMATIC_PAPER_ONLY"
    assert state["last_status"] == "PAPER_ENTRIES_OPENED"
    assert state["last_universe_requested"] == 50
    assert state["last_universe_ranked"] == 7
    assert state["last_paper_entries_opened"] == 1
    assert state["last_paper_entries_rejected"] == 1
    assert state["last_paper_rejection_reasons"] == [
        {"symbol": "INFY", "reason": "DEPTH_REQUIRED"}
    ]
    assert state["last_scan_cycle_id"]
    assert state["last_scan_duration_seconds"] >= 0
    assert state["last_scan_signal_count"] == 1
    assert state["last_scan_audit_status"] == "VALID"
    assert state["last_market_data_audit_status"] == "VALID"
    assert state["last_market_data_audit"]["fresh_quotes"] == 52
    assert state["last_scan_cadence_audit"]["status"] in {"BASELINE", "ON_SCHEDULE", "MISSED_CYCLES"}
    assert state["last_fyers_rest_budget"]["status"] in {"WITHIN_LOCAL_BUDGET", "PAUSED"}
    assert state["last_audit_persisted"] == len(market_data.WATCHLIST) + 1
    assert len(audit_events) == 2
    events = {event: payload for event, payload in audit_events}
    assert set(events) == {"AUTOMATIC_PAPER_SCAN_SUMMARY", "MISSED_TRADE_PROTECTION_CYCLE"}
    assert events["AUTOMATIC_PAPER_SCAN_SUMMARY"]["mode"] == "AUTOMATIC_PAPER_ONLY"
    assert events["AUTOMATIC_PAPER_SCAN_SUMMARY"]["paper_entries_opened"] == 1
    assert events["MISSED_TRADE_PROTECTION_CYCLE"]["scan_cycle_id"] == state["last_scan_cycle_id"]
    assert state["entry_authorized"] is False
    assert state["live_orders_enabled"] is False
