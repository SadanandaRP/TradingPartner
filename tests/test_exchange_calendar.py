import json
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from services import exchange_calendar as calendar


IST = ZoneInfo("Asia/Kolkata")


def _write_seed(path, year=2026):
    path.write_text(json.dumps({
        "exchange": "NSE",
        "calendar_years": [year],
        "holidays": [f"{year}-01-26"],
        "special_sessions": [],
    }), encoding="utf-8")


def test_calendar_loading_is_not_tied_to_the_machine_current_year(tmp_path, monkeypatch):
    seed = tmp_path / "seed.json"
    _write_seed(seed, 2024)
    monkeypatch.setenv("NSE_HOLIDAYS_FILE", str(seed))
    monkeypatch.setenv("NSE_HOLIDAYS_CACHE_FILE", str(tmp_path / "cache.json"))

    result = calendar.load_nse_holidays(require_current_year=False)

    assert result["available"] is True
    assert result["calendar_years"] == [2024]
    assert "2024-01-26" in result["holidays"]


def test_calendar_cache_can_be_the_only_available_calendar_source(tmp_path, monkeypatch):
    cache_path = tmp_path / "cache.json"
    cache_path.write_text(json.dumps({
        "exchange": "NSE",
        "segment": "CM",
        "years": {
            "2028": {
                "holidays": ["2028-01-26", "2028-03-10", "2028-03-22",
                             "2028-03-26", "2028-04-14"],
                "source_url": "https://www.nseindia.com/api/holiday-master?year=2028",
                "source_sha256": "b" * 64,
                "retrieved_at": datetime.now(calendar.timezone.utc).isoformat(),
            }
        },
        "special_sessions": [],
    }), encoding="utf-8")
    monkeypatch.setenv("NSE_HOLIDAYS_FILE", str(tmp_path / "missing-seed.json"))
    monkeypatch.setenv("NSE_HOLIDAYS_CACHE_FILE", str(cache_path))

    result = calendar.load_nse_holidays(require_current_year=False)

    assert result["available"] is True
    assert result["calendar_years"] == [2028]
    assert "2028-01-26" in result["holidays"]


def test_refresh_persists_official_cm_snapshot_and_loads_it(tmp_path, monkeypatch):
    seed = tmp_path / "seed.json"
    _write_seed(seed, 2026)
    cache_path = tmp_path / "cache.json"
    monkeypatch.setenv("NSE_HOLIDAYS_FILE", str(seed))
    monkeypatch.setenv("NSE_HOLIDAYS_CACHE_FILE", str(cache_path))
    monkeypatch.setattr(calendar, "_fetch_nse_cm_holidays", lambda year, timeout=20: {
        "holidays": [f"{year}-01-26", f"{year}-03-10", f"{year}-03-22",
                     f"{year}-03-26", f"{year}-04-14", f"{year}-04-15"],
        "source_url": f"https://www.nseindia.com/api/holiday-master?year={year}",
        "source_sha256": "a" * 64,
        "retrieved_at": datetime.now(calendar.timezone.utc).isoformat(),
    })

    refreshed = calendar.refresh_nse_holiday_calendar({2027})
    loaded = calendar.load_nse_holidays()

    assert refreshed["updated_years"] == [2027]
    assert cache_path.is_file()
    assert 2027 in loaded["calendar_years"]
    assert "2027-03-10" in loaded["holidays"]
    assert loaded["calendar_sources"]["2027"]["source"] == "NSE_OFFICIAL_HOLIDAY_MASTER_CM"
    assert loaded["calendar_sources"]["2027"]["source_sha256"] == "a" * 64


def test_refresh_preserves_superseded_calendar_snapshot(tmp_path, monkeypatch):
    cache_path = tmp_path / "cache.json"
    old_snapshot = {
        "holidays": ["2027-01-26", "2027-03-10", "2027-03-22",
                     "2027-03-26", "2027-04-14"],
        "source_url": "https://www.nseindia.com/api/holiday-master?year=2027",
        "source_sha256": "a" * 64,
        "retrieved_at": "2026-01-01T00:00:00+00:00",
    }
    cache_path.write_text(json.dumps({
        "exchange": "NSE", "segment": "CM",
        "years": {"2027": old_snapshot},
        "history": {}, "special_sessions": [],
    }), encoding="utf-8")
    monkeypatch.setenv("NSE_HOLIDAYS_CACHE_FILE", str(cache_path))
    monkeypatch.setattr(calendar, "_fetch_nse_cm_holidays", lambda year, timeout=20: {
        "holidays": [f"{year}-01-26", f"{year}-03-11", f"{year}-03-22",
                     f"{year}-03-26", f"{year}-04-14"],
        "source_url": f"https://www.nseindia.com/api/holiday-master?year={year}",
        "source_sha256": "b" * 64,
        "retrieved_at": datetime.now(calendar.timezone.utc).isoformat(),
    })

    refreshed = calendar.refresh_nse_holiday_calendar({2027}, force=True)
    stored = json.loads(cache_path.read_text(encoding="utf-8"))

    assert refreshed["updated_years"] == [2027]
    assert stored["years"]["2027"]["source_sha256"] == "b" * 64
    assert stored["history"]["2027"][0]["source_sha256"] == "a" * 64


def test_ensure_calendar_fails_closed_when_required_year_cannot_be_fetched(tmp_path, monkeypatch):
    seed = tmp_path / "seed.json"
    _write_seed(seed, 2026)
    monkeypatch.setenv("NSE_HOLIDAYS_FILE", str(seed))
    monkeypatch.setenv("NSE_HOLIDAYS_CACHE_FILE", str(tmp_path / "cache.json"))

    def unavailable(year, timeout=20):
        raise OSError("NSE unavailable")

    monkeypatch.setattr(calendar, "_fetch_nse_cm_holidays", unavailable)
    result = calendar.ensure_nse_calendar_years({2026, 2027})

    assert result["available"] is False
    assert result["missing_calendar_years"] == [2027]
    assert "2027" in result["refresh"]["errors"]


def test_portfolio_simulator_rejects_unprovenanced_explicit_calendar():
    from services.backtest import simulate_trades
    from services.historical_replay_policy import historical_simulation_kwargs

    with pytest.raises(ValueError, match="EXPLICIT_HISTORICAL_CALENDAR"):
        simulate_trades(
            {}, [], **historical_simulation_kwargs(),
            holidays=set(), special_sessions={},
        )


def test_historical_regime_builder_rejects_unprovenanced_explicit_calendar():
    from services.historical_market_context import build_historical_regime_timeline

    with pytest.raises(ValueError, match="VERIFIED_YEARS"):
        build_historical_regime_timeline(
            {}, {}, [], [], holidays=set(), special_sessions={}
        )


def test_historical_regime_builder_rejects_calendar_missing_input_year():
    from services.historical_market_context import build_historical_regime_timeline

    timestamp = int(datetime(2026, 12, 14, 9, 15, tzinfo=IST).timestamp())
    candle = {
        "timestamp": timestamp, "open": "100", "high": "101",
        "low": "99", "close": "100", "volume": "1000",
    }
    with pytest.raises(ValueError, match="DOES_NOT_COVER_INPUT_DATA_YEARS"):
        build_historical_regime_timeline(
            {}, {}, [candle], [candle],
            holidays=set(), special_sessions={}, calendar_years=[2025],
        )
