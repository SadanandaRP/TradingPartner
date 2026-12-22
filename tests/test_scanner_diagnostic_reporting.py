from pathlib import Path

from services.research_scanner_worker import _research_decisions


def test_research_decisions_merge_stage_diagnostics_for_every_symbol():
    result = {
        "universe_requested": 3,
        "signals": [
            {"symbol": "AAA", "status": "SIGNAL", "score": 82},
            {"symbol": "BBB", "status": "SKIPPED", "reason": "PRICE_FILTER"},
        ],
        "scan_coverage": {
            "requested_symbols": ["AAA", "BBB", "CCC"],
            "symbol_skip_reasons": {"CCC": "DAILY_HISTORY_UNAVAILABLE"},
        },
        "symbol_diagnostics": {
            "AAA": {
                "symbol": "AAA",
                "stages": {
                    "volume_verification": {"status": "VERIFIED"},
                    "rvol": {"status": "PASSED", "value": 1.42},
                },
                "outcome": {"status": "SIGNAL", "score": 82},
                "validation_failures": [],
                "timings_seconds": {"watchlist_volume_verification": 0.012},
            },
            "BBB": {
                "symbol": "BBB",
                "stages": {
                    "volume_verification": {"status": "NOT_REACHED"},
                    "rvol": {"status": "NOT_REACHED", "value": None},
                },
                "outcome": {"status": "SKIPPED", "reason": "PRICE_FILTER"},
                "validation_failures": [],
                "timings_seconds": {},
            },
            "CCC": {
                "symbol": "CCC",
                "stages": {
                    "daily_history": {"status": "FAILED", "candle_count": None},
                    "volume_verification": {"status": "NOT_REACHED"},
                },
                "outcome": {"status": "SKIPPED", "reason": "DAILY_HISTORY_UNAVAILABLE"},
                "validation_failures": [],
                "timings_seconds": {},
            },
        },
    }

    decisions = _research_decisions(result)
    by_symbol = {row["symbol"]: row for row in decisions}

    assert set(by_symbol) == {"AAA", "BBB", "CCC"}
    assert by_symbol["AAA"]["status"] == "SIGNAL"
    assert by_symbol["AAA"]["score"] == 82
    assert by_symbol["AAA"]["diagnostics"]["stages"]["rvol"]["value"] == 1.42
    assert by_symbol["BBB"]["diagnostics"]["stages"]["volume_verification"]["status"] == "NOT_REACHED"
    assert by_symbol["CCC"]["diagnostics"]["stages"]["daily_history"]["candle_count"] is None
    assert by_symbol["CCC"]["reason"] == "DAILY_HISTORY_UNAVAILABLE"


def test_research_decisions_do_not_fabricate_missing_stage_values():
    result = {
        "signals": [],
        "scan_coverage": {"requested_symbols": ["AAA"]},
        "symbol_diagnostics": {
            "AAA": {
                "symbol": "AAA",
                "stages": {"intraday_history": {"status": "NOT_REACHED", "five_minute_candles": None}},
                "outcome": {"status": "DIAGNOSTIC_ONLY"},
            }
        },
    }

    row = _research_decisions(result)[0]
    assert row["diagnostics"]["stages"]["intraday_history"]["five_minute_candles"] is None
    assert row["status"] == "DIAGNOSTIC_ONLY"


def test_scanner_dashboard_renders_canonical_volume_and_per_symbol_diagnostics():
    root = Path(__file__).resolve().parents[1]
    app_js = (root / "static" / "app.js").read_text(encoding="utf-8")

    assert "last_scan_diagnostics" in app_js
    assert "symbol_diagnostics" in app_js
    assert '["volume_verification","Session volume verification"]' in app_js
    assert '["rvol","Time-of-day RVOL"]' in app_js
    assert 'volume_verification:[["Selected for check",stage.checked]' in app_js
    assert 'rvol:[["Relative volume",stage.value]' in app_js


def test_scanner_stage_matrix_shows_ordered_pass_fail_progression_and_stops_after_failure():
    root = Path(__file__).resolve().parents[1]
    app_js = (root / "static" / "app.js").read_text(encoding="utf-8")
    html = (root / "static" / "index.html").read_text(encoding="utf-8")
    css = (root / "static" / "styles.css").read_text(encoding="utf-8")

    assert 'id="scanner-stage-matrix"' in html
    assert "scanner-stage-matrix-count" in html
    assert "STAGES PASSED" in html
    assert '["daily_history","Daily history validation"]' in app_js
    assert '["independent_validation","Independent data and indicator validation"]' in app_js
    assert '["stop_and_runway","Structural stop and runway"]' in app_js
    assert '["trigger_confirmation","Trigger confirmation"]' in app_js
    assert 'const matrixResult=(d,key)=>d?.stages?.[key]||null;' in app_js
    assert 'scanner-stage-reason' in app_js
    assert 'if(stopped)return "<td></td>";' in app_js
    assert ".sort((a,b)=>b.passed-a.passed" in app_js
    assert 'ok?"PASSED":"FAILED"' in app_js
    assert "scanner-stage-pill.pass" in css
    assert "scanner-stage-pill.fail" in css


def test_backend_publishes_every_setup_substage_used_by_scanner_matrix():
    root = Path(__file__).resolve().parents[1]
    strategy = (root / "routers" / "strategy.py").read_text(encoding="utf-8")
    required = (
        '"candidate_eligibility"', '"independent_validation"', '"strategy_evaluation"',
        '"setup_window"', '"impulse"', '"pullback"', '"trigger_confirmation"',
        '"score_validation"', '"stop_and_runway"', '"strategy_setup"',
    )
    for stage_key in required:
        assert stage_key in strategy


def test_research_diagnostic_tables_cover_safe_queue_states_and_empty_columns():
    root = Path(__file__).resolve().parents[1]
    app_js = (root / "static" / "app.js").read_text(encoding="utf-8")
    assert "'QUEUED_FOR_SAFE_WINDOW'" in app_js
    assert "'QUEUED_UNTIL_MARKET_CLOSE'" in app_js
    assert 'colspan="5" class="empty-cell">No sensitivity results.' in app_js
