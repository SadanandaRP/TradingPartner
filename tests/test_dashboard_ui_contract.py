from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "static"


def test_dashboard_has_no_manual_refresh_controls():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    assert 'id="refresh-button"' not in html
    assert 'data-action="refresh"' not in html
    for control_id in ("refresh-data-feed", "start-data-feed-check", "run-premarket"):
        assert f'id="{control_id}"' not in html


def test_no_page_contains_a_manual_refresh_or_reload_button():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    pages = re.findall(r'<section class="page-view[^"]*" id="page-[^"]+">(.*?)</section>', html, re.S)
    page_ids = set(re.findall(r'<section class="page-view[^"]*" id="(page-[^"]+)"', html))
    assert page_ids == {
        "page-overview", "page-markets", "page-scanner", "page-datafeed",
        "page-positions", "page-analytics", "page-system", "page-audit",
        "page-execution", "page-risk", "page-validation",
    }
    assert len(pages) == len(page_ids)
    for page in pages:
        buttons = re.findall(r'<button\b[^>]*>.*?</button>', page, re.S | re.I)
        assert not any(re.search(r"refresh|reload", button, re.I) for button in buttons)
def test_dashboard_assets_use_the_same_cache_version():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    css = re.search(r'href="/static/styles\.css\?v=([^"]+)"', html)
    js = re.search(r'src="/static/app\.js\?v=([^"]+)"', html)
    assert css is not None and js is not None
    assert css.group(1) == js.group(1)


def test_dashboard_has_one_canonical_action_style_block():
    css = (STATIC / "styles.css").read_text(encoding="utf-8")
    marker = "/* Canonical dashboard action system — consistent across every page */"
    assert css.count(marker) == 1
    assert "--dashboard-action-height:36px" in css
    assert ".top-actions>.button" in css
    assert ".page-view .panel-header>.button" in css
    assert ".page-view .scanner-heading-actions" in css
    assert ".dialog-actions>.button" in css
    assert "@media(max-width:760px)" in css
    assert "@media(max-width:420px)" in css


def test_dashboard_action_groups_use_shared_button_classes():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    assert 'id="freeze-button"' in html
    assert 'id="run-scan"' in html
    assert 'class="dialog-actions"' in html
    assert 'id="confirm-cancel"' in html
    assert 'id="confirm-accept"' in html
    # Research validation and missed-pattern audit remain explicit user actions.
    assert 'class="button button-primary" id="run-historical-validation"' in html
    assert 'class="button button-outline" id="run-missed-audit"' in html
def test_overview_uses_api_configured_equity_universe_count():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert 'id="overview-universe-value">— / —' in html
    assert "equity_universe_size" in js
    assert "+' / 50'" not in js


def test_dashboard_never_falls_back_to_a_hardcoded_stock_universe_size():
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "Number(payload.symbols_expected??0)" in js
    assert "payload?.symbols_expected??'—'" in js
    assert "payload.symbols_expected)||50" not in js
    assert "payload?.symbols_expected??50" not in js

def test_socket_transport_indicators_use_authoritative_websocket_lifecycle_state():
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "const connected=p.transport_connected===true;" in js
    assert "p.feed_diagnostics?.transport||{}" in js
    assert "transportDiag.connected??p.transport_connected" in js
    assert "transportDiag.status||p.transport_status" in js


def test_inactive_candles_page_stays_hidden_until_selected():
    css = (STATIC / "styles.css").read_text(encoding="utf-8")
    assert ".page-view.candles-page{display:none;" in css
    assert ".page-view.candles-page.active{display:flex}" in css


def test_candle_dashboard_shows_fyers_feed_start_timestamp():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    socket = (ROOT / "services" / "fyers_data_socket.py").read_text(encoding="utf-8")
    assert 'id="datafeed-started-at"' in html
    assert "socket.last_connect_at" in js
    assert "FEED STARTED · " in js
    assert '"last_connect_at": None' in socket
    assert '"last_connect_at"] = connected_at' in socket


def test_candle_dashboard_omits_next_bar_close_estimate():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    css = (STATIC / "styles.css").read_text(encoding="utf-8")
    assert "NEXT BAR CLOSE" not in html
    assert "datafeed-15m-eta" not in html + js
    assert "next15mSeconds" not in js
    assert "candles-kpi-next" not in css


def test_candle_dashboard_distinguishes_processed_symbols_from_candle_outputs():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "Tick evidence → completed 1m → completed 5m → completed 15m → Candle Store → Rolling Index" in html
    assert "UI RECEIVED" in html
    assert "5 completed 1m constituents" in html
    assert "3 completed 5m constituents" in html
    assert "Candle Store" in html
    assert "Rolling Index" in html
    assert "Builder memory:" in js
def test_data_feed_api_exposes_candle_pipeline_timing_diagnostics():
    api = (ROOT / "routers" / "api.py").read_text(encoding="utf-8")
    assert "def data_feed_quality():" in api
    assert "audit_socket_feed(" in api
    assert '"candle_store": store' in api
    assert '"quote_snapshot_store": quote_snapshot_store' in api
    assert '"scanner_feed_status": "VALID" if scanner_valid else "DEGRADED"' in api
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "candle_quality_coverage" in js
    assert "candle_store" in js



def test_candle_quality_dashboard_excludes_volume_verification():
    api = (ROOT / "routers" / "api.py").read_text(encoding="utf-8")
    audit = (ROOT / "monitoring" / "market_data_audit.py").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    feed_api = api[api.index("def data_feed_quality()"):api.index("@router.get('/dashboard')")]
    assert "audit_socket_feed(" in feed_api
    assert "volume_baseline_valid" not in feed_api
    assert "volume_verified" not in feed_api
    assert "volume_baseline_valid" not in audit
    assert "LOCAL_5M_VOLUME_BASELINE_UNVERIFIED" not in audit
    assert "LOCAL_15M_VOLUME_BASELINE_UNVERIFIED" not in audit
    assert "VOLUME BASELINE TRACE" not in html
    assert "datafeed-volume-diagnostics" not in js
def test_candle_dashboard_exposes_latest_closed_bucket_and_source_timestamps():
    socket = (ROOT / "services" / "fyers_data_socket.py").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert '"latest_closed_bucket": _derived_candle_diagnostic(' in socket
    assert '"constituent_diagnostics": list(built.get("constituent_diagnostics") or [])' in socket
    assert "diag.latest_closed_bucket||{}" in js
    assert "diag.observed_source_timestamps||diag.source_timestamps" in js
    assert "volume_baseline_reason" not in js



def test_one_minute_source_chain_shows_distinct_recent_coverage_counts():
    socket = (ROOT / "services" / "fyers_data_socket.py").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    html = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
    for field in (
        '"recent_completed_minutes": len(recent_completed)',
        '"recent_forming_minutes": len(recent_forming)',
        '"recent_missing_minutes": len(recent_no_trade)',
        '"recent_unconfirmed_minutes": len(recent_unconfirmed)',
        '"recent_feed_gap_minutes": len(recent_feed_gaps)',
    ):
        assert field in socket
    for label in ("completed ", "unconfirmed ", "no-trade/missing ", "feed gaps ", "forming now"):
        assert label in js
    assert "Completed / expected · recent · source-valid" in html
def test_candle_chain_uses_active_bucket_source_timestamps_not_previous_audit_constituents():
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    socket = (ROOT / "services" / "fyers_data_socket.py").read_text(encoding="utf-8")
    assert '"observed_source_timestamps": completed' in socket
    assert '"unconfirmed_source_timestamps": unconfirmed' in socket
    assert "diag.observed_source_timestamps||diag.source_timestamps" in js
    assert "['Unconfirmed',diag.unconfirmed_source_timestamps]" in js
    assert "constituentTimes.length?constituentTimes.join" not in js


def test_scanner_replaces_internal_reason_code_with_setup_explanation_and_preserves_other_details():
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "const rawReason=String(s.reason||s.message||'—');" in js
    assert "const primaryReason=explanation||rawReason.replaceAll('_',' ');" in js
    assert "esc(primaryReason+blockers+validation+quoteBasis+costText+setup)" in js
    assert "valid triggers';" in js


def test_manual_scanner_results_override_stale_worker_diagnostics_until_newer_cycle():
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "const manualResult=state.scanResult" in js
    assert "manualAt>serverScanAt" in js
    assert "last_scan_coverage:manualResult.scan_coverage" in js
    assert "last_scan_validation:manualResult.scan_validation" in js
    assert "last_scan_performance:manualResult.scan_performance" in js
    assert "last_symbol_scan_timings:manualResult.symbol_scan_timings" in js
    assert "last_scan_diagnostics:manualResult.symbol_diagnostics" in js
    assert "state.scanResultAt=Date.now()" in js
    assert "s?.symbol_diagnostics||s?.last_scan_diagnostics" in js
    assert "s?.scan_coverage||s?.last_scan_coverage" in js


def test_scanner_history_preload_is_diagnostic_and_assets_are_synced():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    worker = (ROOT / "services" / "research_scanner_worker.py").read_text(encoding="utf-8")
    preload = (ROOT / "services" / "scanner_history_preload.py").read_text(encoding="utf-8")
    assert 'readiness["history_preload"] = history_preload' in worker
    assert 'readiness["history_preload_is_global_gate"] = False' in worker
    assert 'readiness["symbol_history_policy"] = "PER_SYMBOL_READINESS"' in worker
    assert '"status": "NOT_STARTED"' in preload
    assert '"scanner_rest_calls": 0' in preload
    css_version = re.search(r'href="/static/styles\.css\?v=([^"]+)"', html)
    js_version = re.search(r'src="/static/app\.js\?v=([^"]+)"', html)
    assert css_version and js_version and css_version.group(1) == js_version.group(1)
def test_scanner_uses_cache_only_history_and_websocket_only_quotes():
    strategy = (ROOT / "routers" / "strategy.py").read_text(encoding="utf-8")
    assert "load_instrument_tick_sizes(allow_network=False)" in strategy
    assert strategy.count("require_cached=True") >= 3
    assert "allow_rest_fallback=False" in strategy
    assert "SCANNER_INTRADAY_HISTORY_BUDGET_SECONDS" not in strategy


def test_candle_page_exposes_live_rolling_indicator_snapshots_without_rest_or_recalculation():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    api = (ROOT / "routers" / "api.py").read_text(encoding="utf-8")
    rolling = (ROOT / "services" / "rolling_indicators.py").read_text(encoding="utf-8")
    for field in ("ADX 14", "EMA 20", "ATR 14", "VWAP", "RELATIVE VOLUME 20",
                  'id="rolling-indicator-table"', 'id="rolling-indicator-summary"'):
        assert field in html
    assert "rolling_indicator_universe" in api
    assert "rolling_indicators = rolling_indicator_snapshot()" in api
    assert "rollingSymbols[symbol]" in js
    assert "latest_5m_timestamp" in js and "latest_15m_timestamp" in js
    assert "get_indicator_snapshot" in rolling
    assert "fetch_history" not in rolling


def test_all_symbol_decision_ledger_shows_compact_pipeline_and_expandable_evidence():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    for heading in (
        "SYMBOL", "DECISION &amp; REASON", "PIPELINE CHECKS",
        "SETUP INPUTS &amp; WINDOWS", "RISK &amp; PAPER ENTRY",
        "VALIDATION &amp; TIMINGS",
    ):
        assert heading in html
    for stage in (
        "Daily history validation", "Daily context calculation",
        "Intraday feed and quote validation", "Candidate eligibility",
        "Session volume verification", "Time-of-day RVOL", "Final candidate ranking",
        "Independent data and indicator validation", "Strategy evaluation execution",
        "Setup window availability", "Directional impulse", "Pullback retracement",
        "Trigger confirmation", "Minimum score validation", "Structural stop and runway",
        "Final strategy setup",
        "Paper entry", "All setup windows and trigger attempts",
        "Risk checks, validation and failures", "Execution, blockers and audit trail",
    ):
        assert stage in js
    assert 'colspan="6"' in js
    assert '["volume_verification","Session volume verification"]' in js
    assert '["rvol","Time-of-day RVOL"]' in js


def test_dashboard_refresh_isolates_panel_render_failures_and_missing_optional_elements():
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "function safeRender(name,fn)" in js
    assert "const premarketTable=$('premarket-table');if(premarketTable)" in js
    assert "const scanTable=$('scan-table');if(scanTable)" in js
    assert "safeRender('analytics'" in js
    assert "safeRender('system health'" in js


def test_dashboard_refresh_queues_visibility_refresh_and_fences_stale_position_responses():
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "if(state.busy){refreshQueued=true;return;}" in js
    assert "refreshQueued&&!document.hidden" in js
    assert "generation!==positionRefreshGeneration" in js
    assert "generation!==refreshGeneration" in js



def test_positions_dashboard_renders_actual_guardian_cycle_actions():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    api = (ROOT / "routers" / "api.py").read_text(encoding="utf-8")
    worker = (ROOT / "services" / "paper_guardian_worker.py").read_text(encoding="utf-8")
    assert 'id="guardian-actions-table"' in html
    assert "m?.management_actions" in js
    assert "management_actions_cycle_at" in js
    assert 'guardian_state.get("last_actions")' in api
    assert "last_actions=actions" in worker


def test_positions_dashboard_describes_target_as_non_executable_runway_reference():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "not an automatic take-profit or exit trigger" in html
    assert "trailing stop and protective exit rules" in html
    assert "2R RUNWAY REF" in js
    assert "2R runway ref" in js
    assert "target is an automatic simulated take-profit trigger" not in html



def test_data_feed_quality_api_and_dashboard_use_the_same_response_contract():
    api = (ROOT / "routers" / "api.py").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    feed_api = api[api.index("def data_feed_quality()"):api.index("@router.post('/data-feed/quality/start')")]
    assert '"scanner_feed_audit": audit' in feed_api
    assert '"data_preparation": data_preparation' in feed_api
    assert '"candle_missing_symbols": candle_missing_symbols' in feed_api
    assert '"by_timeframe": coverage_by_timeframe' in feed_api
    assert 'p.scanner_feed_audit||{}' in js
    assert 'p.candle_missing_symbols||{}' in js
    assert 'p.data_preparation||{}' in js
    assert "quality[tf]||{}" in js
