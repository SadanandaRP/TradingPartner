from datetime import date
import pytest

from services import scanner_history_preload as preload


def test_full_intraday_preload_uses_three_non_overlapping_five_minute_windows(monkeypatch):
    calls = []
    persisted = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days, kwargs["end_date"], kwargs["use_cache"]))
        return [{"timestamp": 1}]

    monkeypatch.setattr("services.fyers_history.fetch_history", fake_fetch)
    monkeypatch.setattr(
        "services.fyers_history.persist_history_cache",
        lambda symbol, resolution, days, end_date, rows:
            persisted.append((symbol, resolution, days, end_date, len(rows)))
    )

    end = date(2026, 12, 15)
    preload._fetch_full_intraday("NSE:RELIANCE-EQ", 23, end)

    assert [item[2] for item in calls] == [8, 8, 7]
    assert all(item[4] is False for item in calls)
    assert calls[0][3] == end
    assert calls[1][3] < calls[0][3]
    assert calls[2][3] < calls[1][3]
    assert [item[2] for item in persisted] == [8, 8, 7]


def test_index_intraday_preload_also_uses_full_fresh_window(monkeypatch):
    calls = []
    monkeypatch.setattr(
        "services.fyers_history.fetch_history",
        lambda symbol, resolution, days, **kwargs:
            calls.append((symbol, resolution, days, kwargs["use_cache"])) or [{"timestamp": 1}],
    )
    monkeypatch.setattr("services.fyers_history.persist_history_cache", lambda *a, **k: None)

    preload._fetch_full_intraday("NSE:NIFTY50-INDEX", 23, date(2026, 12, 15))

    assert [item[2] for item in calls] == [8, 8, 7]
    assert all(item[3] is False for item in calls)


def test_intraday_preload_does_not_reuse_existing_database_history(monkeypatch):
    end = date(2026, 12, 15)
    cached_rows = [{"timestamp": 1, "open": "100", "high": "101",
                    "low": "99", "close": "100", "volume": "1000"}]
    calls = []
    monkeypatch.setattr(
        preload, "_fetch_full_intraday",
        lambda symbol, days, end_date: calls.append((symbol, days, end_date)),
    )
    monkeypatch.setattr("services.fyers_history.read_history_candles", lambda *a: cached_rows)
    monkeypatch.setattr(
        preload, "_intraday_history_validation",
        lambda *a: {"valid": True, "sessions": [f"S{i}" for i in range(20)]},
    )

    result = preload._preload_intraday("NSE:RELIANCE-EQ", 23, end)

    assert calls == [("NSE:RELIANCE-EQ", 23, end)]
    assert result["source"] == "FYERS_FULL_HISTORY_PRELOAD"
    assert result["candles"] == 1


def test_daily_preload_always_fetches_full_history_without_cache_reuse(monkeypatch):
    from datetime import datetime

    local_date = date(2026, 12, 16)
    sessions = [f"2026-11-{day:02d}" for day in range(25, 31)]
    sessions += [f"2026-12-{day:02d}" for day in range(1, 16)]
    monkeypatch.setattr(preload, "_expected_sessions", lambda day: sessions[-20:])
    rows = [{
        "timestamp": int(datetime.fromisoformat(day + "T12:00:00+05:30").timestamp()),
        "open": "100", "high": "101", "low": "99", "close": "100", "volume": "1000",
    } for day in sessions]
    calls = []
    monkeypatch.setattr(
        "services.fyers_history.fetch_history",
        lambda symbol, resolution, days, **kwargs:
            calls.append((symbol, resolution, days, kwargs["use_cache"])) or rows,
    )
    monkeypatch.setattr("services.fyers_history.persist_history_cache", lambda *a, **k: None)
    monkeypatch.setattr("services.fyers_history.read_history_candles", lambda *a: rows)

    result = preload._preload_daily("NSE:RELIANCE-EQ", local_date)

    assert calls == [("NSE:RELIANCE-EQ", "D", 35, False)]
    assert result["source"] == "FYERS_FULL_DAILY_PRELOAD"
    assert result["candles"] == 21
    assert result["latest_session"] == "2026-12-15"


def test_preload_symbol_preserves_database_or_history_failure_detail(monkeypatch):
    monkeypatch.setattr(
        preload, "_preload_daily",
        lambda *args, **kwargs: {
            "candles": 21, "latest_session": "2026-12-15", "source": "FYERS_FULL_DAILY_PRELOAD",
        },
    )
    monkeypatch.setattr(
        preload, "_preload_intraday",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("HISTORY_CACHE_DATABASE_WRITE_FAILED")),
    )

    symbol, ready, errors = preload._preload_symbol(
        "NSE:RELIANCE-EQ", equity=True, local_date=date(2026, 12, 16),
    )

    assert symbol == "NSE:RELIANCE-EQ"
    assert ready is False
    assert any("HISTORY_CACHE_DATABASE_WRITE_FAILED" in item for item in errors)
    row = preload.snapshot()["symbols"][symbol]
    assert row["intraday_status"] == "FAILED"
    assert "HISTORY_CACHE_DATABASE_WRITE_FAILED" in row["intraday_error"]


@pytest.fixture(autouse=True)
def isolate_preload_stop_event():
    preload._stop.clear()
    yield
    preload._stop.clear()
