from datetime import date, timedelta

from services import scanner_history_preload as preload


def test_equity_full_preload_uses_the_same_three_non_overlapping_five_minute_windows(monkeypatch):
    calls = []
    persisted = []

    def fake_fetch(symbol, resolution, days, **kwargs):
        calls.append((symbol, resolution, days, kwargs["end_date"]))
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
    assert calls[0][3] == end
    assert calls[1][3] < calls[0][3]
    assert calls[2][3] < calls[1][3]
    assert [item[2] for item in persisted] == [8, 8, 7]


def test_index_full_preload_uses_one_twenty_day_five_minute_window(monkeypatch):
    calls = []
    monkeypatch.setattr(
        "services.fyers_history.fetch_history",
        lambda symbol, resolution, days, **kwargs:
            calls.append((symbol, resolution, days, kwargs["end_date"])) or [{"timestamp": 1}],
    )
    monkeypatch.setattr(
        "services.fyers_history.persist_history_cache",
        lambda *args, **kwargs: None,
    )

    preload._fetch_full_intraday(
        "NSE:NIFTY50-INDEX", 20, date(2026, 12, 15),
    )

    assert len(calls) == 1
    assert calls[0][1:3] == ("5", 20)


def test_complete_intraday_database_cache_is_reused_without_rest(monkeypatch):
    end = date(2026, 12, 15)
    cached_rows = [{"timestamp": 1, "open": "100", "high": "101",
                    "low": "99", "close": "100", "volume": "1000"}]
    monkeypatch.setattr(
        "services.fyers_history.read_history_candles",
        lambda *args, **kwargs: cached_rows,
    )
    monkeypatch.setattr(
        preload, "_intraday_history_validation",
        lambda *args, **kwargs: {"valid": True, "sessions": [f"S{i}" for i in range(20)]},
    )
    monkeypatch.setattr(preload, "_cache_equity_intraday_windows", lambda *args, **kwargs: None)

    def forbidden_rest(*args, **kwargs):
        raise AssertionError("A complete startup database cache must be reused without REST.")

    monkeypatch.setattr("services.fyers_history.fetch_history", forbidden_rest)

    result = preload._preload_intraday("NSE:RELIANCE-EQ", 23, end)

    assert result["source"] == "SQLITE_REUSED"
    assert result["candles"] == 1


def test_preload_symbol_preserves_database_or_history_failure_detail(monkeypatch):
    monkeypatch.setattr(
        preload, "_preload_daily",
        lambda *args, **kwargs: {
            "candles": 21, "latest_session": "2026-12-15", "source": "SQLITE_REUSED",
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


def test_daily_preload_refreshes_recent_tail_to_confirm_previous_session(monkeypatch):
    from datetime import datetime

    local_date = date(2026, 12, 16)
    sessions = [f"2026-11-{day:02d}" for day in range(25, 31)]
    sessions += [f"2026-12-{day:02d}" for day in range(1, 16)]
    monkeypatch.setattr(preload, "_expected_sessions", lambda day: sessions[-20:])
    cached_rows = [{
        "timestamp": int(datetime.fromisoformat(day + "T12:00:00+05:30").timestamp()),
        "open": "100", "high": "101", "low": "99", "close": "100", "volume": "1000",
    } for day in sessions]
    monkeypatch.setattr(
        "services.fyers_history.read_history_candles",
        lambda *args, **kwargs: cached_rows,
    )
    monkeypatch.setattr(
        "services.fyers_history.persist_history_cache",
        lambda *args, **kwargs: None,
    )
    monkeypatch.setattr("services.fyers_history.history_candle_saved_at", lambda *args: 0)
    calls = []
    monkeypatch.setattr(
        "services.fyers_history.fetch_history",
        lambda symbol, resolution, days, **kwargs:
            calls.append((symbol, resolution, days, kwargs.get("use_cache"))) or cached_rows,
    )

    result = preload._preload_daily("NSE:RELIANCE-EQ", local_date)

    assert calls == [("NSE:RELIANCE-EQ", "D", 5, False)]
    assert result["source"] == "FYERS_INCREMENTAL_TAIL_REFRESH"
    assert result["candles"] == 21
    assert result["latest_session"] == "2026-12-15"


def test_daily_cache_fetched_after_previous_close_is_reused_without_rest(monkeypatch):
    from datetime import datetime

    local_date = date(2026, 12, 16)
    sessions = [f"2026-11-{day:02d}" for day in range(25, 31)]
    sessions += [f"2026-12-{day:02d}" for day in range(1, 16)]
    monkeypatch.setattr(preload, "_expected_sessions", lambda day: sessions[-20:])
    cached_rows = [{
        "timestamp": int(datetime.fromisoformat(day + "T12:00:00+05:30").timestamp()),
        "open": "100", "high": "101", "low": "99", "close": "100", "volume": "1000",
    } for day in sessions]
    monkeypatch.setattr(
        "services.fyers_history.read_history_candles",
        lambda *args, **kwargs: cached_rows,
    )
    monkeypatch.setattr(
        "services.fyers_history.persist_history_cache",
        lambda *args, **kwargs: None,
    )
    after_close = datetime.fromisoformat("2026-12-15T16:30:00+05:30").timestamp()
    monkeypatch.setattr(
        "services.fyers_history.history_candle_saved_at",
        lambda *args: after_close,
    )

    def forbidden_rest(*args, **kwargs):
        raise AssertionError("A complete after-close daily cache must be reused without REST.")

    monkeypatch.setattr("services.fyers_history.fetch_history", forbidden_rest)

    result = preload._preload_daily("NSE:RELIANCE-EQ", local_date)

    assert result["source"] == "SQLITE_REUSED"
    assert result["candles"] == 21
    assert result["latest_session"] == "2026-12-15"


def test_incomplete_intraday_cache_refreshes_only_recent_tail(monkeypatch):
    end = date(2026, 12, 15)
    cached_rows = [{"timestamp": 1, "open": "100", "high": "101",
                    "low": "99", "close": "100", "volume": "1000"}]
    reads = iter([cached_rows, cached_rows])
    monkeypatch.setattr(
        "services.fyers_history.read_history_candles",
        lambda *args, **kwargs: next(reads),
    )
    validations = iter([
        {"valid": False, "sessions": [], "missing_expected_sessions": ["2026-12-15"]},
        {"valid": True, "sessions": [f"S{i}" for i in range(20)]},
    ])
    monkeypatch.setattr(
        preload, "_intraday_history_validation",
        lambda *args, **kwargs: next(validations),
    )
    monkeypatch.setattr(
        "services.fyers_history.persist_history_cache",
        lambda *args, **kwargs: None,
    )
    monkeypatch.setattr(preload, "_cache_equity_intraday_windows", lambda *args, **kwargs: None)
    calls = []
    monkeypatch.setattr(
        "services.fyers_history.fetch_history",
        lambda symbol, resolution, days, **kwargs:
            calls.append((symbol, resolution, days, kwargs.get("use_cache"))) or cached_rows,
    )

    result = preload._preload_intraday("NSE:RELIANCE-EQ", 23, end)

    assert calls == [("NSE:RELIANCE-EQ", "5", 5, False)]
    assert result["source"] == "SQLITE_INCREMENTAL_TAIL_REFRESH"
