from datetime import date,datetime,timedelta
from zoneinfo import ZoneInfo
from services.market_context import time_of_day_relative_volume

IST=ZoneInfo("Asia/Kolkata")

def _session(day,volume,missing_index=None):
    start=datetime(day.year,day.month,day.day,9,15,tzinfo=IST)
    rows=[]
    for i in range(6):
        if i==missing_index:continue
        ts=int((start+timedelta(minutes=5*i)).timestamp())
        rows.append({"timestamp":ts,"open":"100","high":"101","low":"99","close":"100","volume":str(volume)})
    return rows

def test_tod_rvol_compares_cumulative_volume_at_same_time_across_20_sessions():
    current=date(2026,12,7)
    rows=[]
    for offset in range(1,21):
        rows.extend(_session(current-timedelta(days=offset),100))
    rows.extend(_session(current,200))
    assert time_of_day_relative_volume(rows)==2

def test_tod_rvol_fails_closed_when_20_complete_reference_sessions_are_unavailable():
    current=date(2026,12,7)
    rows=[]
    for offset in range(1,21):
        rows.extend(_session(current-timedelta(days=offset),100,missing_index=3 if offset==1 else None))
    rows.extend(_session(current,200))
    assert time_of_day_relative_volume(rows) is None

def test_tod_rvol_requires_current_session_bars_to_be_contiguous():
    current=date(2026,12,7)
    rows=[]
    for offset in range(1,21):rows.extend(_session(current-timedelta(days=offset),100))
    rows.extend(_session(current,200,missing_index=2))
    assert time_of_day_relative_volume(rows) is None


def test_tod_relative_volume_normalizes_epoch_millisecond_candles():
    current=date(2026,12,7)
    rows=[]
    for offset in range(1,21):
        rows.extend(_session(current-timedelta(days=offset),100))
    rows.extend(_session(current,200))
    millisecond_rows=[{**row,"timestamp":row["timestamp"]*1000} for row in rows]
    assert time_of_day_relative_volume(millisecond_rows)==2

def test_tod_rvol_normalizes_epoch_millisecond_timestamps():
    current=date(2026,12,7)
    rows=[]
    for offset in range(1,21):
        rows.extend({**x,"timestamp":x["timestamp"]*1000}
                    for x in _session(current-timedelta(days=offset),100))
    rows.extend({**x,"timestamp":x["timestamp"]*1000}
                for x in _session(current,200))
    assert time_of_day_relative_volume(rows)==2


def test_tod_rvol_reuses_unchanged_prior_session_volume_prefixes():
    from services.market_context import _session_volume_prefixes

    _session_volume_prefixes.cache_clear()
    current=date(2026,12,7)
    rows=[]
    for offset in range(1,21):
        rows.extend(_session(current-timedelta(days=offset),100))
    rows.extend(_session(current,200))

    first=time_of_day_relative_volume(rows)
    first_info=_session_volume_prefixes.cache_info()
    second=time_of_day_relative_volume(rows)
    second_info=_session_volume_prefixes.cache_info()

    assert first == second == 2
    assert second_info.hits >= first_info.hits + 20


def test_tod_rvol_cache_invalidates_when_a_session_volume_changes():
    from services.market_context import _session_volume_prefixes

    _session_volume_prefixes.cache_clear()
    current=date(2026,12,7)
    rows=[]
    for offset in range(1,21):
        rows.extend(_session(current-timedelta(days=offset),100))
    rows.extend(_session(current,200))

    assert time_of_day_relative_volume(rows) == 2
    changed=[dict(row) for row in rows]
    prior_stamp=changed[0]["timestamp"]
    changed[0]["volume"]="200"
    assert changed[0]["timestamp"] == prior_stamp
    assert time_of_day_relative_volume(changed) is not None
    assert _session_volume_prefixes.cache_info().misses >= 22


def test_tod_rvol_diagnostic_identifies_current_session_gap_and_reference_shortfall():
    from services.market_context import time_of_day_relative_volume_diagnostic

    current=date(2026,12,7)
    rows=[]
    for offset in range(1,21):
        rows.extend(_session(current-timedelta(days=offset),100,
                             missing_index=2 if offset==1 else None))
    rows.extend(_session(current,200,missing_index=2))
    result=time_of_day_relative_volume_diagnostic(rows)

    assert result["value"] is None
    assert result["diagnostics"]["reason"] == "CURRENT_SESSION_GAP_IN_SESSION_PREFIX"
    assert result["diagnostics"]["current_session"]["first_missing_timestamp"] is not None

