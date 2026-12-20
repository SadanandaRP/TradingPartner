from types import SimpleNamespace

import core.database as database
from core.database import initialize_database
from services.entry_authority import authorize_paper_entry


def _prepare(monkeypatch, tmp_path, db_name):
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal

    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / db_name)))
    initialize_database()
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(market_session, "market_session_status", lambda *a, **k: {
        "status": "OPEN", "session_date": "2026-12-07", "calendar_verified": True,
        "is_trading_day": True, "market_open": True, "entry_window_allowed_by_clock": True,
    })
    monkeypatch.setattr(journal, "verify_chain", lambda: {"valid": True})


def _valid_quote():
    return {
        "symbol": "ABC", "fyers_symbol": "NSE:ABC-EQ", "source": "FYERS",
        "last_trade_age_seconds": 1, "spread_pct": "0.04", "volume": 10000,
        "quote_valid": True, "quote_fresh": True, "entry_eligible": True,
        "bid": "99.95", "ask": "100.00",
        "bid_depth_qty": 1000, "ask_depth_qty": 1000,
        "bid_top_qty": 500, "ask_top_qty": 500,
        "depth_valid": True, "depth_source": "FYERS_DEPTH",
    }


def test_automatic_paper_mode_bypasses_only_calibration_and_release_gates(tmp_path, monkeypatch):
    import services.entry_authority as authority

    _prepare(monkeypatch, tmp_path, "automatic-paper.db")
    monkeypatch.setattr(authority, "assess_quality", lambda **kwargs: {"status": "VALID", "reasons": []})
    monkeypatch.setattr(authority, "_validated_local_candle_evidence", lambda *a, **k: {"valid": True, "reason": None})

    result = authorize_paper_entry(
        quote=_valid_quote(), phase="PHASE_1_VALIDATION", instrument_valid=True,
        candles_complete=True, automatic_paper_mode=True,
    )
    assert result["authorized"] is True
    assert result["mode"] == "AUTOMATIC_PAPER_EXPERIMENT"
    assert result["risk_cap_pct"] == "2.00"
    assert result["max_positions"] == 2
    assert result["gates"]["paper_mode"]["passed"] is True
    assert result["gates"]["valid_fyers_quote"]["passed"] is True
    assert result["gates"]["symbol_candles"]["passed"] is True
    assert result["gates"]["instrument"]["passed"] is True
    assert result["live_orders_enabled"] is False


def test_automatic_paper_mode_does_not_require_l2_depth(tmp_path, monkeypatch):
    import services.entry_authority as authority

    _prepare(monkeypatch, tmp_path, "automatic-paper-depth.db")
    monkeypatch.setattr(authority, "assess_quality", lambda **kwargs: {"status": "VALID", "reasons": []})
    monkeypatch.setattr(authority, "_validated_local_candle_evidence", lambda *a, **k: {"valid": True, "reason": None})
    quote = _valid_quote()
    quote.update({"depth_valid": False, "depth_source": None})
    quote.pop("bid_depth_qty")
    quote.pop("ask_depth_qty")
    quote.pop("bid_top_qty")
    quote.pop("ask_top_qty")

    result = authorize_paper_entry(
        quote=quote, phase="PHASE_1_VALIDATION", instrument_valid=True,
        candles_complete=True, automatic_paper_mode=True,
    )
    assert result["authorized"] is True
    assert result["gates"]["valid_fyers_quote"]["passed"] is True
    assert result["live_orders_enabled"] is False
