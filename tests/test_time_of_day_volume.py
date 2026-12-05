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
