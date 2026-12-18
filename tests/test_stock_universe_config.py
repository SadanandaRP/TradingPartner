from core.config import (
    DEFAULT_STOCK_UNIVERSE_SIZE,
    configured_stock_universe_size,
    resolve_stock_universe_size,
)
from services.market_data import _AVAILABLE_WATCHLIST, _configured_watchlist


def test_stock_universe_defaults_to_full_available_roster():
    available_count = len(_AVAILABLE_WATCHLIST)
    assert resolve_stock_universe_size(None, available_count=available_count) == available_count
    assert resolve_stock_universe_size("", available_count=available_count) == available_count


def test_stock_universe_selects_requested_number_in_stable_order():
    available = {"AAA": "NSE:AAA-EQ", "BBB": "NSE:BBB-EQ", "CCC": "NSE:CCC-EQ"}
    size, selected = _configured_watchlist(available, "2")
    assert size == 2
    assert list(selected.items()) == [("AAA", "NSE:AAA-EQ"), ("BBB", "NSE:BBB-EQ")]


def test_configured_stock_universe_matches_resolved_count_and_sector_map():
    from services.market_data import STOCK_UNIVERSE_SIZE, WATCHLIST, SECTOR_MAP

    assert len(WATCHLIST) == STOCK_UNIVERSE_SIZE
    assert set(SECTOR_MAP) == set(WATCHLIST)
    assert list(WATCHLIST.items()) == list(_AVAILABLE_WATCHLIST.items())[:STOCK_UNIVERSE_SIZE]


def test_stock_universe_accepts_trimmed_integer_and_rejects_invalid_or_out_of_range_values():
    assert resolve_stock_universe_size(" 2 ", available_count=50) == 2
    for raw in ("0", "-1", str(len(_AVAILABLE_WATCHLIST) + 1), "1.5", "abc", "02"):
        try:
            resolve_stock_universe_size(raw, available_count=len(_AVAILABLE_WATCHLIST))
        except RuntimeError:
            continue
        raise AssertionError(f"invalid STOCK_UNIVERSE_SIZE accepted: {raw!r}")


def test_stock_universe_setting_is_centralized_in_core_config():
    from core.config import settings
    from services.market_data import STOCK_UNIVERSE_SIZE

    assert settings.stock_universe_size == STOCK_UNIVERSE_SIZE
    assert settings.stock_universe_size == DEFAULT_STOCK_UNIVERSE_SIZE
    assert settings.validate_stock_universe_size(len(_AVAILABLE_WATCHLIST)) == STOCK_UNIVERSE_SIZE


def test_core_config_rejects_unavailable_roster_sizes_and_noncanonical_integers():
    for raw in ("0", "-1", "51", "1.5", "abc", "02"):
        try:
            resolve_stock_universe_size(raw, available_count=50)
        except RuntimeError:
            continue
        raise AssertionError(f"invalid STOCK_UNIVERSE_SIZE accepted: {raw!r}")


def test_project_env_overrides_stale_windows_environment_variable(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("STOCK_UNIVERSE_SIZE=50\n", encoding="utf-8")

    assert configured_stock_universe_size(env_file, environ={"STOCK_UNIVERSE_SIZE": "26"}) == "50"


def test_process_environment_is_fallback_when_project_env_does_not_define_universe(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("APP_ENV=LOCAL_DEV_ONLY\n", encoding="utf-8")

    assert configured_stock_universe_size(env_file, environ={"STOCK_UNIVERSE_SIZE": "26"}) == "26"


def test_blank_project_env_value_falls_back_to_process_environment(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("STOCK_UNIVERSE_SIZE=\n", encoding="utf-8")

    assert configured_stock_universe_size(env_file, environ={"STOCK_UNIVERSE_SIZE": "26"}) == "26"


def test_dashboard_universe_panels_do_not_use_a_hardcoded_50_fallback():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    app_js = (root / "static" / "app.js").read_text(encoding="utf-8")
    index_html = (root / "static" / "index.html").read_text(encoding="utf-8")
    assert "p?.total||50" not in app_js
    assert "Number(v?.symbols_total)||50" not in app_js
    assert "0 / 50" not in index_html
    assert "overview-universe-value" in app_js
    assert "datafeed-1m-symbols" in app_js
    assert 'id="datafeed-1m-symbols"' in index_html


def test_launcher_refuses_to_attach_to_an_existing_dashboard_process():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    launcher = (root / "launch_pc_app.py").read_text(encoding="utf-8")
    assert "_assert_dashboard_port_available" in launcher
    assert "already responding on 127.0.0.1:8501" in launcher
