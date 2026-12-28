from datetime import datetime, date, timezone
from zoneinfo import ZoneInfo

from services.historical_validation_worker import (
    _five_minute_coverage, _daily_history_is_ready,
    _last_completed_session_end_date,
)

IST = ZoneInfo("Asia/Kolkata")


def _session_rows(day, *, omit=()):
    start = int(datetime.combine(day, datetime.min.time(), tzinfo=IST).replace(
        hour=9, minute=15
    ).timestamp())
    omitted = set(omit)
    return [
        {"timestamp": start + index * 300}
        for index in range(75) if index not in omitted
    ]


def test_five_minute_coverage_reports_complete_nse_session():
    session = date(2026, 12, 14)
    now = datetime(2026, 12, 14, 16, 0, tzinfo=IST)
    result = _five_minute_coverage(
        _session_rows(session), start_date=session, end_date=session,
        holidays=set(), now=now,
    )
    assert result["status"] == "COMPLETE"
    assert result["expected_candles"] == 75
    assert result["observed_candles"] == 75
    assert result["missing_candles"] == 0
    assert result["coverage_pct"] == "100"


def test_five_minute_coverage_reports_missing_bars_without_repairing_series():
    session = date(2026, 12, 14)
    now = datetime(2026, 12, 14, 16, 0, tzinfo=IST)
    rows = _session_rows(session, omit=(0, 12, 74))
    result = _five_minute_coverage(
        rows, start_date=session, end_date=session, holidays=set(), now=now,
    )
    assert result["status"] == "GAPS_DETECTED"
    assert result["expected_candles"] == 75
    assert result["observed_candles"] == 72
    assert result["missing_candles"] == 3
    assert len(result["gap_samples"]) == 3
    assert result["policy"] == "NO_SYNTHETIC_CANDLES_DUPLICATE_OR_UNEXPECTED_ROWS_REJECTED"
    assert len(rows) == 72


def test_five_minute_coverage_excludes_holidays_and_uncompleted_current_bars():
    session = date(2026, 12, 14)
    holiday = date(2026, 12, 15)
    now = datetime(2026, 12, 15, 9, 22, tzinfo=IST)
    rows = _session_rows(session)
    result = _five_minute_coverage(
        rows, start_date=session, end_date=holiday,
        holidays={holiday.isoformat()}, now=now,
    )
    assert result["sessions_expected"] == 1
    assert result["expected_candles"] == 75
    assert result["missing_candles"] == 0

def test_daily_history_requires_the_last_21_completed_nse_sessions():
    from datetime import timedelta

    holiday = date(2026, 12, 14)
    as_of = date(2026, 12, 16)
    days = []
    day = as_of
    while len(days) < 21:
        day -= timedelta(days=1)
        if day.weekday() < 5 and day != holiday:
            days.append(day)
    days.reverse()
    rows = []
    for day in days:
        stamp = int(datetime.combine(day, datetime.min.time(), tzinfo=IST).replace(
            hour=9, minute=15
        ).timestamp())
        rows.append({
            "timestamp": stamp, "open": "100", "high": "102",
            "low": "99", "close": "101", "volume": "1000",
        })
    assert _daily_history_is_ready(rows, as_of_date=as_of, holidays={holiday.isoformat()})
    assert not _daily_history_is_ready(rows[:-1], as_of_date=as_of,
                                       holidays={holiday.isoformat()})


def test_active_nse_session_is_excluded_until_scheduled_close():
    session = date(2026, 12, 14)
    before_close = datetime(2026, 12, 14, 12, 0, tzinfo=IST).astimezone(
        timezone.utc
    )
    after_close = datetime(2026, 12, 14, 16, 0, tzinfo=IST).astimezone(
        timezone.utc
    )
    assert _last_completed_session_end_date(session, before_close, set()) == date(2026, 12, 11)
    assert _last_completed_session_end_date(session, after_close, set()) == session


def test_partial_replay_chunk_keeps_observed_bars_and_reports_gap(monkeypatch):
    from services import historical_validation_worker as worker

    day = date(2026, 12, 7)
    now = datetime(2026, 12, 7, 16, 0, tzinfo=IST)
    rows = [{
        "timestamp": int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp()),
        "open": "100", "high": "101", "low": "99", "close": "100", "volume": "10",
    }]

    def fetch(symbol, resolution, days, **kwargs):
        assert kwargs["return_incomplete_for_replay"] is True
        assert kwargs["cache_validator"](rows) is False
        return rows

    monkeypatch.setattr(worker, "fetch_history", fetch)
    monkeypatch.setattr(worker, "history_diagnostics", lambda *a, **kw: {
        "source": "FYERS_REST_INCOMPLETE_NOT_CACHED", "coverage_validated": False
    })
    observed, diagnostics, errors = worker._fetch_history_range(
        "AAA", "5", start_date=day, end_date=day, max_request_calendar_days=98,
        now=now, holidays=set(), special_sessions={},
    )
    assert observed == rows
    assert diagnostics["chunks_requested"] == 1
    assert diagnostics["chunks_completed"] == 1
    assert errors[0]["request_failed"] is False
    assert errors[0]["coverage_check"]["missing_candles"] == 74


def test_provider_failure_preserves_its_cause(monkeypatch):
    from services import historical_validation_worker as worker

    def unavailable(*args, **kwargs):
        raise worker.MarketDataUnavailable("provider unavailable")

    monkeypatch.setattr(worker, "fetch_history", unavailable)
    day = date(2026, 12, 7)
    observed, diagnostics, errors = worker._fetch_history_range(
        "AAA", "5", start_date=day, end_date=day, max_request_calendar_days=98,
        now=datetime(2026, 12, 7, 16, 0, tzinfo=IST), holidays=set(), special_sessions={},
    )
    assert observed == []
    assert diagnostics["chunks_requested"] == 1
    assert errors[0]["error"] == "provider unavailable"


def test_history_adapter_returns_incomplete_replay_without_caching(monkeypatch):
    import sys
    import time
    import types
    import pytest
    from services import fyers_history as history

    telemetry = types.ModuleType("services.fyers_rest_telemetry")
    telemetry.record_request = lambda *args, **kwargs: "test"
    telemetry.record_outcome = lambda *args, **kwargs: None
    monkeypatch.setitem(sys.modules, "services.fyers_rest_telemetry", telemetry)
    timestamp = int(datetime(2026, 12, 7, 9, 15, tzinfo=IST).timestamp())

    def provider(*args, **kwargs):
        kwargs["dispatch_timestamp_callback"](time.time())
        return {"s": "ok", "candles": [[timestamp, 100, 101, 99, 100, 10]]}

    monkeypatch.setattr(history, "run_fyers_rest_call", provider)
    monkeypatch.setattr(history, "_CACHE", {})
    monkeypatch.setattr(history, "_HISTORY_DIAGNOSTICS", {})
    writes = []
    monkeypatch.setattr(history, "_write_daily_disk_cache", lambda *a: writes.append(a))
    monkeypatch.setattr(history, "persist_history_cache", lambda *a: writes.append(a))
    monkeypatch.setattr(history, "_capture_history_sample", lambda *a, **kw: None)
    kwargs = dict(resolution="5", days=1, end_date=date(2026, 12, 7),
                  use_cache=False, cache_validator=lambda rows: False)
    with pytest.raises(history.MarketDataUnavailable, match="coverage validation"):
        history.fetch_history("NSE:TEST-EQ", **kwargs)
    rows = history.fetch_history("NSE:TEST-EQ", **kwargs, return_incomplete_for_replay=True)
    assert len(rows) == 1
    assert rows[0]["timestamp"] == timestamp
    assert history.history_diagnostics("NSE:TEST-EQ", "5", 1, date(2026, 12, 7))[
        "coverage_validated"
    ] is False
    assert history._CACHE == {}
    assert writes == []

def test_provider_failure_in_recent_chunk_does_not_skip_older_history(monkeypatch):
    from services import historical_validation_worker as worker

    calls = []
    older_timestamp = int(datetime(2026, 1, 15, 9, 15, tzinfo=IST).timestamp())
    older_row = {
        "timestamp": older_timestamp, "open": "100", "high": "101",
        "low": "99", "close": "100", "volume": "1000",
    }

    def fetch(symbol, resolution, days, **kwargs):
        calls.append(kwargs["end_date"])
        if len(calls) == 1:
            raise worker.MarketDataUnavailable("recent chunk unavailable")
        if len(calls) == 2:
            return [older_row]
        return []

    monkeypatch.setattr(worker, "fetch_history", fetch)
    monkeypatch.setattr(worker, "history_diagnostics", lambda *a, **kw: {
        "source": "FYERS_REST", "coverage_validated": True
    })

    observed, diagnostics, errors = worker._fetch_history_range(
        "AAA", "D",
        start_date=date(2026, 1, 1),
        end_date=date(2026, 3, 15),
        max_request_calendar_days=30,
        now=datetime(2026, 3, 16, 16, 0, tzinfo=IST),
        holidays=set(), special_sessions={},
    )

    assert len(calls) == 3
    assert observed == [older_row]
    assert diagnostics["chunks_requested"] == 3
    assert diagnostics["chunks_completed"] == 2
    assert len(errors) == 1
    assert errors[0]["error"] == "recent chunk unavailable"

