from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
HTML = (ROOT / "static" / "index.html").read_text(encoding="utf-8")
JS = (ROOT / "static" / "app.js").read_text(encoding="utf-8")


def test_no_manual_refresh_controls_remain_on_any_dashboard_page():
    assert 'data-action="refresh"' not in HTML
    for control_id in ("refresh-button", "refresh-data-feed", "start-data-feed-check", "run-premarket"):
        assert f'id="{control_id}"' not in HTML
    assert not re.search(r"<button[^>]*>[^<]*Refresh (?:quotes|status|analysis)", HTML, re.I)


def test_retired_refresh_controls_have_no_event_handlers():
    for name in ("refreshDataFeedButton", "startDataFeedButton", "globalRefreshButton", "refreshButton"):
        assert name not in JS
    assert "run-premarket" not in JS


def test_background_dashboard_updates_remain_enabled():
    assert "await refreshAll();" in JS
    assert "setInterval(()=>{if(!document.hidden)refreshAll()},60000)" in JS
    assert "refreshDataFeedQuality()},5000)" in JS
