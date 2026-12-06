from types import SimpleNamespace
from datetime import datetime
from zoneinfo import ZoneInfo

import core.database as database
from core.database import initialize_database
from services.entry_authority import authorize_paper_entry


def test_owner_experimental_mode_bypasses_only_calibration_and_release_gates(tmp_path, monkeypatch):
    import services.entry_authority as authority
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal

    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / "owner-paper.db")))
    initialize_database()
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(market_session, "market_session_status", lambda *a, **k: {
        "status": "OPEN", "session_date": "2026-12-07", "calendar_verified": True,
        "is_trading_day": True, "entry_window_allowed_by_clock": True,
    })
    monkeypatch.setattr(journal, "verify_chain", lambda: {"valid": True})
    monkeypatch.setattr(authority, "assess_quality", lambda **kwargs: {"status": "VALID", "reasons": []})

    quote = {
        "symbol": "ABC", "fyers_symbol": "NSE:ABC-EQ", "source": "FYERS",
        "last_trade_age_seconds": 1, "spread_pct": "0.04", "volume": 10000,
        "bid_depth_qty": 1000, "ask_depth_qty": 1000,
        "bid_top_qty": 500, "ask_top_qty": 500,
        "depth_valid": True, "depth_source": "FYERS_DEPTH",
    }
    result = authorize_paper_entry(
        quote=quote, phase="PHASE_1_VALIDATION", instrument_valid=True,
        candles_complete=True, owner_experimental_paper=True,
    )
    assert result["authorized"] is True
    assert result["mode"] == "OWNER_APPROVED_EXPERIMENTAL_PAPER"
    assert result["risk_cap_pct"] == "0.10"
    assert result["max_positions"] == 4
    assert result["gates"]["calibration_evidence"]["status"] == "BYPASSED_BY_OWNER_EXPERIMENTAL_MODE"
    assert result["gates"]["paper_release_approval"]["status"] == "BYPASSED_BY_OWNER_EXPERIMENTAL_MODE"
    assert result["live_orders_enabled"] is False


def test_owner_experimental_mode_still_blocks_missing_verified_depth(tmp_path, monkeypatch):
    import services.entry_authority as authority
    import services.clock_health as clock_health
    import services.market_session as market_session
    import core.journal as journal

    monkeypatch.setattr(database, "settings", SimpleNamespace(database_path=str(tmp_path / "owner-paper-depth.db")))
    initialize_database()
    monkeypatch.setattr(clock_health, "get_clock_health", lambda: {"status": "VALID"})
    monkeypatch.setattr(market_session, "market_session_status", lambda *a, **k: {
        "status": "OPEN", "session_date": "2026-12-07", "calendar_verified": True,
        "is_trading_day": True, "entry_window_allowed_by_clock": True,
    })
    monkeypatch.setattr(journal, "verify_chain", lambda: {"valid": True})
    monkeypatch.setattr(authority, "assess_quality", lambda **kwargs: {"status": "VALID", "reasons": []})

    quote = {
        "symbol": "ABC", "fyers_symbol": "NSE:ABC-EQ", "source": "FYERS",
        "last_trade_age_seconds": 1, "spread_pct": "0.04", "volume": 10000,
        "depth_valid": False, "depth_source": None,
    }
    result = authorize_paper_entry(
        quote=quote, phase="PHASE_1_VALIDATION", instrument_valid=True,
        candles_complete=True, owner_experimental_paper=True,
    )
    assert result["authorized"] is False
    assert "execution_depth" in result["failed_gates"]
    assert result["live_orders_enabled"] is False
