from datetime import datetime
from zoneinfo import ZoneInfo

from monitoring.market_data_audit import audit_scan_cadence, audit_socket_feed


def _symbol_health(age=2, age5=60, age15=300):
    return {
        "quote_fresh": True,
        "quote_age_seconds": age,
        # Equity fixtures model the independently validated last-trade clock.
        "last_trade_fresh": True,
        "last_trade_age_seconds": age,
        "candles": {
            "5m": {"completed_candles": 10, "latest_completed_age_seconds": age5, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
            "15m": {"completed_candles": 5, "latest_completed_age_seconds": age15, "latest_volume_baseline_valid": True, "all_constituents_socket_observed": True},
        },
    }


def test_socket_feed_audit_requires_fresh_quotes_and_completed_candles():
    expected = ["NSE:RELIANCE-EQ", "NSE:INDIAVIX-INDEX"]
    snapshot = {
        "connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False},
        "recovery_required": False,
        "symbol_health": {
            "NSE:RELIANCE-EQ": _symbol_health(),
            "NSE:INDIAVIX-INDEX": {
                "quote_fresh": True, "quote_age_seconds": 1,
                "candles": {"5m": {"completed_candles": 2, "latest_completed_age_seconds": 30, "all_constituents_socket_observed": True}},
            },
        },
    }
    result = audit_socket_feed(snapshot, expected_symbols=expected, now_epoch=1000)
    assert result["status"] == "VALID"
    assert result["fresh_quotes"] == 2
    assert result["symbols_with_local_5m_candle_records"] == expected
    assert result["symbols_with_valid_local_5m"] == expected
    assert result["local_5m_candle_records_count"] == 2
    assert result["valid_local_5m_symbols_count"] == 2
    assert result["entry_authorized"] is False



def test_socket_feed_audit_rejects_history_bootstrap_as_live_candle_coverage():
    row = _symbol_health()
    row["candles"] = {
        "5m": {
            "completed_candles": 0, "latest_completed_age_seconds": None,
            "history_bootstrap": {
                "completed_candles": 12, "latest_completed_age_seconds": 120,
                "source": "FYERS_HISTORY_BOOTSTRAP",
            },
        },
        "15m": {
            "completed_candles": 0, "latest_completed_age_seconds": None,
            "history_bootstrap": {
                "completed_candles": 4, "latest_completed_age_seconds": 300,
                "source": "FYERS_HISTORY_BOOTSTRAP",
            },
        },
    }
    result = audit_socket_feed(
        {"connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": False, "symbol_health": {"NSE:RELIANCE-EQ": row}},
        expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000,
    )
    assert result["status"] == "VALID"
    assert result["symbols_missing_live_5m"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_using_5m_history_fallback"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_missing_5m"] == []


def test_history_seeded_15m_record_is_not_live_validated_coverage():
    row = _symbol_health()
    row["candles"]["15m"].update(
        completed_candles=5,
        latest_completed_age_seconds=30,
        latest_volume_baseline_valid=False,
        all_constituents_socket_observed=False,
    )
    result = audit_socket_feed(
        {
            "connected": True,
            "message_queue_diagnostics": {
                "last_queue_age_ms": 1, "oldest_pending_age_ms": 0,
                "pending": 0, "overflow_latched": False,
            },
            "recovery_required": False,
            "symbol_health": {"NSE:RELIANCE-EQ": row},
        },
        expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=["NSE:RELIANCE-EQ"],
        now_epoch=datetime(2026, 12, 8, 9, 31, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp(),
    )
    assert result["symbols_with_local_15m_candle_records"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_with_live_local_15m_candle_records"] == []
    assert result["symbols_with_valid_local_15m"] == []
    assert result["symbols_missing_15m"] == ["NSE:RELIANCE-EQ"]


def test_fresh_history_bootstrap_is_reported_separately_from_live_5m_readiness():
    row = _symbol_health()
    row["candles"]["5m"].update(
        completed_candles=0,
        latest_completed_age_seconds=None,
        latest_volume_baseline_valid=False,
        history_bootstrap={
            "completed_candles": 12,
            "latest_completed_age_seconds": 120,
            "source": "FYERS_HISTORY_BOOTSTRAP",
        },
    )
    result = audit_socket_feed(
        {
            "connected": True,
            "message_queue_diagnostics": {
                "last_queue_age_ms": 1, "oldest_pending_age_ms": 0,
                "pending": 0, "overflow_latched": False,
            },
            "recovery_required": False,
            "symbol_health": {"NSE:RELIANCE-EQ": row},
        },
        expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000,
    )
    assert result["status"] == "VALID"
    assert result["symbols_missing_live_5m"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_using_5m_history_fallback"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_missing_5m"] == []
    assert result["entry_authorized"] is False


def test_socket_feed_audit_does_not_accept_stale_history_bootstrap():
    row = _symbol_health()
    row["candles"]["5m"].update(completed_candles=0, latest_completed_age_seconds=None)
    row["candles"]["15m"].update(completed_candles=0, latest_completed_age_seconds=None)
    row["candles"]["5m"]["history_bootstrap"] = {
        "completed_candles": 12, "latest_completed_age_seconds": 900,
        "source": "FYERS_HISTORY_BOOTSTRAP",
    }
    row["candles"]["15m"]["history_bootstrap"] = {
        "completed_candles": 4, "latest_completed_age_seconds": 1500,
        "source": "FYERS_HISTORY_BOOTSTRAP",
    }
    result = audit_socket_feed(
        {"connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": False, "symbol_health": {"NSE:RELIANCE-EQ": row}},
        expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000,
    )
    assert result["status"] == "VALID"
    assert result["symbols_missing_5m"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_missing_5m_reasons"]["NSE:RELIANCE-EQ"] == [
        "NO_COMPLETED_LOCAL_5M_BAR",
        "LOCAL_5M_COMPLETED_AGE_UNAVAILABLE",
    ]
    assert result["symbols_missing_15m"] == []

def test_audit_exposes_required_15m_universe_and_local_coverage_counts():
    row = _symbol_health()
    result = audit_socket_feed(
        {
            "connected": True,
            "message_queue_diagnostics": {
                "last_queue_age_ms": 1, "oldest_pending_age_ms": 0,
                "pending": 0, "overflow_latched": False,
            },
            "recovery_required": False,
            "symbol_health": {"NSE:RELIANCE-EQ": row},
        },
        expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=["NSE:RELIANCE-EQ"],
        now_epoch=1000,
    )
    assert result["required_15m_symbols_count"] == 1
    assert result["symbols_with_local_15m_candle_records"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_with_valid_local_15m"] == ["NSE:RELIANCE-EQ"]


def test_equity_local_5m_volume_unverified_is_diagnostic_not_global_feed_blocker():
    equity = _symbol_health()
    equity["candles"]["5m"]["latest_volume_baseline_valid"] = False
    index = _symbol_health()
    index["candles"]["5m"]["latest_volume_baseline_valid"] = False
    result = audit_socket_feed(
        {"connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": False, "symbol_health": {
            "NSE:RELIANCE-EQ": equity, "NSE:NIFTY50-INDEX": index,
        }},
        expected_symbols=["NSE:RELIANCE-EQ", "NSE:NIFTY50-INDEX"],
        now_epoch=1000,
    )
    assert result["status"] == "VALID"
    assert result["symbols_missing_5m"] == []
    assert result["symbols_with_valid_local_5m"] == ["NSE:RELIANCE-EQ", "NSE:NIFTY50-INDEX"]
    assert "volume_integrity_is_candidate_level" not in result
    assert "volume_quality" not in result["per_symbol_candle_diagnostics"][0]["5m"]


def test_socket_observed_15m_with_unverified_volume_does_not_block_feed():
    row = _symbol_health()
    row["candles"]["15m"]["latest_volume_baseline_valid"] = False
    result = audit_socket_feed(
        {
            "connected": True,
            "message_queue_diagnostics": {
                "last_queue_age_ms": 1, "oldest_pending_age_ms": 0,
                "pending": 0, "overflow_latched": False,
            },
            "recovery_required": False,
            "symbol_health": {"NSE:RELIANCE-EQ": row},
        },
        expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=["NSE:RELIANCE-EQ"],
        now_epoch=datetime(2026, 12, 8, 9, 31, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp(),
    )
    assert result["status"] == "VALID"
    assert result["symbols_missing_15m"] == []
    assert result["symbols_with_valid_local_15m"] == ["NSE:RELIANCE-EQ"]


def test_stock_15m_is_diagnostic_unless_explicitly_required():
    row = _symbol_health()
    row["candles"]["15m"] = {"completed_candles": 0, "latest_completed_age_seconds": None}
    snapshot = {"connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": False,
                "symbol_health": {"NSE:RELIANCE-EQ": row}}
    # Exercise the audit after the first 15-minute interval is due in the NSE
    # session. Before 09:30 IST, the production audit correctly treats 15m as
    # not-yet-due, even when the symbol is explicitly configured as required.
    after_first_15m_close = datetime(
        2026, 12, 8, 9, 31, tzinfo=ZoneInfo("Asia/Kolkata")
    ).timestamp()
    normal = audit_socket_feed(
        snapshot, expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=after_first_15m_close
    )
    strict = audit_socket_feed(
        snapshot, expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=["NSE:RELIANCE-EQ"], now_epoch=after_first_15m_close
    )
    assert normal["status"] == "VALID"
    assert normal["symbols_missing_15m"] == []
    assert strict["status"] == "VALID"
    assert strict["symbols_missing_15m"] == ["NSE:RELIANCE-EQ"]


def test_socket_feed_audit_reports_each_missing_or_stale_symbol():
    expected = ["NSE:RELIANCE-EQ", "NSE:TCS-EQ"]
    snapshot = {
        "connected": False, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False},
        "recovery_required": True,
        "symbol_health": {"NSE:RELIANCE-EQ": _symbol_health(age=30, age5=900, age15=1600)},
    }
    result = audit_socket_feed(snapshot, expected_symbols=expected, now_epoch=1000)
    assert result["status"] == "DEGRADED"
    assert result["stale_or_missing_quotes"] == expected
    assert result["symbols_missing_5m"] == expected
    assert result["symbols_missing_15m"] == []
    assert result["entry_authorized"] is False



def test_socket_feed_audit_uses_scanner_six_minute_completed_bar_limit():
    result = audit_socket_feed(
        {"connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": False,
         "symbol_health": {"NSE:RELIANCE-EQ": _symbol_health(age5=361)}},
        expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000,
    )
    assert result["status"] == "VALID"
    assert result["symbols_missing_5m"] == ["NSE:RELIANCE-EQ"]


def test_socket_feed_audit_rejects_non_finite_and_negative_ages():
    snapshot = {"symbol_health": {"NSE:RELIANCE-EQ": _symbol_health(age=float("nan"), age5=-1)}}
    result = audit_socket_feed(snapshot, expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000)
    assert result["status"] == "DEGRADED"
    assert result["stale_or_missing_quotes"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_missing_5m"] == ["NSE:RELIANCE-EQ"]


def test_scan_cadence_counts_missed_intervals_without_authorizing_entries():
    result = audit_scan_cadence(previous_completed_epoch=1000, current_started_epoch=1960)
    assert result["status"] == "MISSED_CYCLES"
    assert result["missed_cycles"] == 3
    assert result["entry_authorized"] is False


def test_scan_cadence_handles_baseline_and_invalid_clock():
    baseline = audit_scan_cadence(previous_completed_epoch=None, current_started_epoch=1000)
    invalid = audit_scan_cadence(previous_completed_epoch=1001, current_started_epoch=1000)
    assert baseline["status"] == "BASELINE"
    assert invalid["status"] == "INVALID_CLOCK"


def test_complete_cached_feed_is_still_degraded_when_socket_is_disconnected():
    result = audit_socket_feed(
        {"connected": False, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": True,
         "symbol_health": {"NSE:RELIANCE-EQ": _symbol_health()}},
        expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000,
    )
    assert result["status"] == "DEGRADED"



def test_socket_feed_audit_accepts_only_explicit_complete_5m_derived_15m_fallback():
    row = _symbol_health(age15=1400)
    row["candles"]["15m"]["history_derived_from_5m"] = {
        "completed_candles": 3,
        "latest_completed_timestamp": 1796804100,
        "latest_completed_age_seconds": 480,
        "source": "FYERS_HISTORY_5M_DERIVED_15M",
        "constituent_count": 3,
    }
    result = audit_socket_feed(
        {"connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": False, "symbol_health": {"NSE:RELIANCE-EQ": row}},
        expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=["NSE:RELIANCE-EQ"],
        now_epoch=datetime(2026, 12, 9, 12, 38, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp(),
    )
    assert result["status"] == "VALID"
    assert result["symbols_missing_15m"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_using_15m_5m_fallback"] == []
    assert result["entry_authorized"] is False


def test_socket_feed_audit_rejects_incomplete_or_stale_5m_derived_15m_fallback():
    row = _symbol_health(age15=1400)
    row["candles"]["15m"]["history_derived_from_5m"] = {
        "completed_candles": 1,
        "latest_completed_timestamp": 1796804100,
        "latest_completed_age_seconds": 480,
        "source": "FYERS_HISTORY_5M_DERIVED_15M",
        "constituent_count": 2,
    }
    result = audit_socket_feed(
        {"connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": False, "symbol_health": {"NSE:RELIANCE-EQ": row}},
        expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=["NSE:RELIANCE-EQ"],
        now_epoch=datetime(2026, 12, 9, 12, 38, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp(),
    )
    assert result["status"] == "VALID"
    assert result["symbols_missing_15m"] == ["NSE:RELIANCE-EQ"]
    row["candles"]["15m"]["history_derived_from_5m"].update(
        completed_candles=3, constituent_count=3, latest_completed_age_seconds=1300
    )
    stale = audit_socket_feed(
        {"connected": True, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False}, "recovery_required": False, "symbol_health": {"NSE:RELIANCE-EQ": row}},
        expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=["NSE:RELIANCE-EQ"],
        now_epoch=datetime(2026, 12, 9, 12, 38, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp(),
    )
    assert stale["symbols_missing_15m"] == ["NSE:RELIANCE-EQ"]



def test_socket_feed_audit_blocks_reconnect_gap_even_when_market_data_is_fresh():
    result = audit_socket_feed({
        "connected": True, "recovery_required": False, "reconnect_gap_detected": True,
        "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False},
        "symbol_health": {"NSE:RELIANCE-EQ": _symbol_health()},
    }, expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000)
    assert result["status"] == "DEGRADED"
    assert result["reconnect_gap_detected"] is True


def test_socket_feed_audit_blocks_queue_backlog_and_stale_processing():
    result = audit_socket_feed({
        "connected": True, "recovery_required": False,
        "message_queue_diagnostics": {"last_queue_age_ms": 1200, "oldest_pending_age_ms": 2200, "pending": 501, "overflow_latched": False},
        "symbol_health": {"NSE:RELIANCE-EQ": _symbol_health()},
    }, expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000)
    assert result["status"] == "DEGRADED"
    assert result["queue_status"] == "DEGRADED"


def test_socket_feed_audit_can_require_exact_1m_session_continuity():
    row = _symbol_health()
    row["local_1m_session_continuity"] = {
        "status": "DEGRADED", "completed_minutes": 10,
        "expected_minutes_from_open": 12, "missing_minutes": 2,
        "source": "OBSERVED_1M_ROWS_ONLY",
    }
    result = audit_socket_feed({
        "connected": True, "recovery_required": False, "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False},
        "symbol_health": {"NSE:RELIANCE-EQ": row},
    }, expected_symbols=["NSE:RELIANCE-EQ"], now_epoch=1000, require_1m_continuity=True)
    assert result["status"] == "VALID"
    assert result["symbols_missing_1m_continuity"] == ["NSE:RELIANCE-EQ"]


def test_audit_reports_missing_live_1m_symbols_and_respects_first_close():
    expected = ["NSE:RELIANCE-EQ", "NSE:TCS-EQ", "NSE:INFY-EQ"]
    rows = {symbol: _symbol_health() for symbol in expected}
    rows["NSE:RELIANCE-EQ"]["candles"]["1m"] = {
        "completed_candles": 3, "all_constituents_socket_observed": True,
    }
    rows["NSE:TCS-EQ"]["candles"]["1m"] = {
        "completed_candles": 2, "all_constituents_socket_observed": False,
    }
    rows["NSE:INFY-EQ"]["candles"]["1m"] = {
        "completed_candles": 0, "all_constituents_socket_observed": False,
    }
    snapshot = {
        "connected": True,
        "message_queue_diagnostics": {"last_queue_age_ms": 1, "oldest_pending_age_ms": 0, "pending": 0, "overflow_latched": False},
        "recovery_required": False, "symbol_health": rows,
    }
    after_first_minute = datetime(2026, 12, 8, 9, 17, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()
    result = audit_socket_feed(snapshot, expected_symbols=expected, now_epoch=after_first_minute)
    assert result["symbols_with_live_local_1m_candle_records"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_missing_1m"] == ["NSE:TCS-EQ", "NSE:INFY-EQ"]
    assert result["required_1m_symbols_count"] == 3
    assert result["entry_authorized"] is False

    before_first_minute = datetime(2026, 12, 8, 9, 15, 30, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()
    early = audit_socket_feed(snapshot, expected_symbols=expected, now_epoch=before_first_minute)
    assert early["symbols_missing_1m"] == []
    assert early["symbols_1m_not_yet_due"] == expected



def test_socket_feed_audit_emits_15m_diagnostics_for_non_required_symbols():
    row = _symbol_health()
    result = audit_socket_feed(
        {
            "connected": True,
            "message_queue_diagnostics": {
                "last_queue_age_ms": 1, "oldest_pending_age_ms": 0,
                "pending": 0, "overflow_latched": False,
            },
            "recovery_required": False,
            "symbol_health": {"NSE:RELIANCE-EQ": row},
        },
        expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=[],
        now_epoch=1000,
    )

    diagnostics = result["per_symbol_candle_diagnostics"][0]["15m"]
    assert diagnostics["required"] is False
    assert diagnostics["valid"] is False
    assert diagnostics["price_quality"] == "UNKNOWN"
    assert diagnostics["completed_count"] == 0
    assert diagnostics["age_seconds"] is None
    assert diagnostics["reasons"] == ["NOT_REQUIRED"]



def test_global_feed_gate_ignores_candle_trade_and_continuity_gaps():
    row = _symbol_health()
    row["last_trade_fresh"] = False
    row["last_trade_age_seconds"] = 120
    row["candles"] = {}
    row["local_1m_session_continuity"] = {
        "status": "DEGRADED", "completed_minutes": 1, "missing_minutes": 20,
        "source": "OBSERVED_1M_ROWS_ONLY",
    }
    result = audit_socket_feed(
        {
            "connected": True,
            "recovery_required": False,
            "message_queue_diagnostics": {
                "pending": 0, "overflow_latched": False,
            },
            "symbol_health": {"NSE:RELIANCE-EQ": row},
        },
        expected_symbols=["NSE:RELIANCE-EQ"],
        required_15m_symbols=["NSE:RELIANCE-EQ"],
        now_epoch=datetime(2026, 12, 8, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata")).timestamp(),
        require_1m_continuity=True,
    )
    assert result["status"] == "VALID"
    assert result["queue_status"] == "VALID"
    assert result["stale_or_missing_last_trades"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_missing_5m"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_missing_15m"] == ["NSE:RELIANCE-EQ"]
    assert result["symbols_missing_1m_continuity"] == ["NSE:RELIANCE-EQ"]
    assert result["entry_authorized"] is False


def test_empty_queue_does_not_require_a_previous_processing_age():
    result = audit_socket_feed(
        {
            "connected": True,
            "recovery_required": False,
            "message_queue_diagnostics": {
                "pending": 0, "overflow_latched": False,
            },
            "symbol_health": {"NSE:RELIANCE-EQ": _symbol_health()},
        },
        expected_symbols=["NSE:RELIANCE-EQ"],
        now_epoch=1000,
    )
    assert result["queue_status"] == "VALID"
    assert result["status"] == "VALID"


def test_quote_stream_allows_isolated_stale_symbol_but_rejects_widespread_staleness():
    expected = [f"NSE:STOCK{i}-EQ" for i in range(10)]
    rows = {symbol: _symbol_health() for symbol in expected}
    rows[expected[0]]["quote_fresh"] = False
    rows[expected[0]]["quote_age_seconds"] = 30
    base = {
        "connected": True,
        "recovery_required": False,
        "message_queue_diagnostics": {
            "pending": 0, "overflow_latched": False,
        },
        "symbol_health": rows,
    }
    isolated = audit_socket_feed(base, expected_symbols=expected, now_epoch=1000)
    assert isolated["quote_stream_status"] == "VALID"
    assert isolated["status"] == "VALID"
    for symbol in expected[1:3]:
        rows[symbol]["quote_fresh"] = False
        rows[symbol]["quote_age_seconds"] = 30
    widespread = audit_socket_feed(base, expected_symbols=expected, now_epoch=1000)
    assert widespread["quote_stream_status"] == "DEGRADED"
    assert widespread["status"] == "DEGRADED"
