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
    assert len(pages) == 11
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
    assert 'id="run-historical-validation"' in html
    assert 'id="run-missed-audit"' in html
    assert 'class="audit-actions"' in html
    assert 'class="dialog-actions"' in html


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
    assert "feed.transport_connected===true" in js
    assert "p.feed_diagnostics?.transport||{}" in js
    assert "transportDiag.connected??p.transport_connected" in js
    assert "transportDiag.status||p.transport_status" in js
    assert "const fyersConnected=f.connected===true" not in js


def test_candle_dashboard_distinguishes_processed_symbols_from_candle_outputs():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "Audit 1-minute source" in html
    assert "Aggregate 5-minute" in html
    assert "Aggregate 15-minute" in html
    assert "SYMBOLS PROCESSED" in html
    assert "bars present" in js
    assert "ALL 3 PASSES PROCESSED" in js
    assert "checked 1m" in js
    assert "Processed/checked counts are audit coverage, not successful candle counts." in (ROOT / "routers" / "api.py").read_text(encoding="utf-8")

def test_data_feed_api_exposes_candle_pipeline_timing_diagnostics():
    api = (ROOT / "routers" / "api.py").read_text(encoding="utf-8")
    assert '"phase_timings": dict(candle_build_progress.get("phase_timings") or {})' in api
    assert '"between_passes_ms": dict(candle_build_progress.get("between_passes_ms") or {})' in api
    assert '"cycle_timing": dict(candle_build_progress.get("cycle_timing") or {})' in api
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert "const phaseTimings=progress.phase_timings||{};" in js
    assert "const waits=progress.between_passes_ms||{};" in js
    assert "const cycle=progress.cycle_timing||{};" in js



def test_candle_quality_dashboard_separates_price_source_volume_and_feed_validity():
    api = (ROOT / "routers" / "api.py").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    assert '"symbols_with_volume_verified_candle": len(volume_verified)' in api
    assert '"symbols_with_feed_valid_candle": len(feed_valid_symbols)' in api
    assert '"feed_valid_required_symbols": feed_required_count' in api
    assert '"volume_verification_required_symbols": sum(1 for symbol in expected_symbols if not symbol.endswith("-INDEX"))' in api
    assert "symbols have completed 15m candles, but their volume baselines are unverified" in api
    assert "symbols have completed 5m candles, but their volume baselines are unverified" in api
    assert "symbols missing recent completed 5m candles" not in api
    assert "volumeVerified:Number(m.symbols_with_volume_verified_candle||0)" in js
    assert "feedValid:Number(m.symbols_with_feed_valid_candle||0)" in js
    assert "volumeRequired:Number(m.volume_verification_required_symbols??expected)" in js
    assert "VOLUME-VERIFIED" in html
    assert "FEED-VALID" in html
    assert "<th>VOLUME-VERIFIED</th><th>FEED-VALID</th>" in html


def test_candle_dashboard_exposes_latest_closed_bucket_and_constituent_reasons():
    socket = (ROOT / "services" / "fyers_data_socket.py").read_text(encoding="utf-8")
    js = (STATIC / "app.js").read_text(encoding="utf-8")
    assert '"latest_closed_bucket": _derived_candle_diagnostic(' in socket
    assert '"constituent_diagnostics": list(built.get("constituent_diagnostics") or [])' in socket
    assert "diag.latest_closed_bucket||{}" in js
    assert "constituents.map(c=>" in js
