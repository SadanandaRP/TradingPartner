from pathlib import Path
import re


ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "static"


def test_dashboard_has_no_global_header_refresh_control():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    header = re.search(r"<header class=\"topbar\">(.*?)</header>", html, re.S)
    assert header is not None
    assert 'id="refresh-button"' not in header.group(1)
    assert 'id="refresh-button"' not in html


def test_dashboard_keeps_only_explicit_page_level_refresh_actions():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    assert 'data-action="refresh"' in html
    assert 'id="refresh-data-feed"' in html
    assert 'id="refresh-button"' not in html


def test_dashboard_assets_use_the_same_cache_version():
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    css = re.search(r'href="/static/styles\.css\?v=([^"]+)"', html)
    js = re.search(r'src="/static/app\.js\?v=([^"]+)"', html)
    assert css is not None and js is not None
    assert css.group(1) == js.group(1) == "canonical-ui-system-3"


def test_dashboard_has_one_canonical_action_style_block():
    css = (STATIC / "styles.css").read_text(encoding="utf-8")
    marker = "/* Canonical dashboard UI system — one source of truth for page actions */"
    assert css.count(marker) == 1
    assert "/* Unified action placement:" not in css
    assert "/* Global button system — apply to every workspace" not in css
