from services.market_data import (
    _AVAILABLE_WATCHLIST,
    _configured_watchlist,
    _resolve_stock_universe_size,
)


def test_stock_universe_defaults_to_full_available_roster():
    assert _resolve_stock_universe_size(None, available_count=50) == 50
    assert _resolve_stock_universe_size("", available_count=50) == 50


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


def test_stock_universe_rejects_invalid_or_out_of_range_values():
    for raw in ("0", "-1", "51", "1.5", "abc", " 2 "):
        try:
            _resolve_stock_universe_size(raw, available_count=50)
        except RuntimeError:
            continue
        raise AssertionError(f"invalid STOCK_UNIVERSE_SIZE accepted: {raw!r}")
