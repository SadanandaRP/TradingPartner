from datetime import datetime, date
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
    assert result["policy"] == "NO_SYNTHETIC_CANDLES_AFFECTED_SYMBOLS_QUARANTINED"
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
        __import__("datetime").timezone.utc
    )
    after_close = datetime(2026, 12, 14, 16, 0, tzinfo=IST).astimezone(
        __import__("datetime").timezone.utc
    )
    assert _last_completed_session_end_date(session, before_close, set()) == date(2026, 12, 11)
    assert _last_completed_session_end_date(session, after_close, set()) == session
