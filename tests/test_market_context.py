from datetime import datetime
from zoneinfo import ZoneInfo
from services.market_context import market_regime, time_of_day_relative_volume_diagnostic

IST=ZoneInfo("Asia/Kolkata")

def _candles(direction="up",count=60,interval=300,start_minute=15):
    rows=[]
    price=1000.0
    start=int(datetime(2026,12,7,9,start_minute,tzinfo=IST).timestamp())
    for i in range(count):
        step=2.0 if direction=="up" else -2.0
        o=price
        c=price+step
        rows.append({"timestamp":start+i*interval,"open":str(o),
          "high":str(max(o,c)+0.5),"low":str(min(o,c)-0.5),
          "close":str(c),"volume":"10000"})
        price=c
    return rows

def _inputs(direction="up",vix="15",adv=20,dec=5):
    return (_candles(direction,count=60,interval=300),
            _candles(direction,count=30,interval=900),vix,adv,dec)

def test_market_regime_requires_breadth_and_vix():
    result=market_regime([],[],"12",15,10)
    assert result["entries_allowed"] is False
    assert result["reason"]=="INSUFFICIENT_INDEX_OR_VIX_DATA"

def test_market_regime_high_volatility_blocks_entries():
    result=market_regime(*_inputs(vix="26",adv=20,dec=5))
    assert result["regime"]=="HIGH_VOLATILITY"
    assert result["entries_allowed"] is False

def test_market_regime_classifies_strong_bullish_from_completed_data():
    result=market_regime(*_inputs("up","15",20,5))
    assert result["regime"]=="STRONG_BULLISH"
    assert result["entries_allowed"] is True
    assert result["plus_di14"]>result["minus_di14"]

def test_market_regime_classifies_strong_bearish_from_completed_data():
    result=market_regime(*_inputs("down","15",5,20))
    assert result["regime"]=="STRONG_BEARISH"
    assert result["entries_allowed"] is True
    assert result["minus_di14"]>result["plus_di14"]

def test_market_regime_rejects_missing_first_15m_candle():
    index5=_candles(count=60,interval=300)
    index15=_candles(count=30,interval=900,start_minute=30)
    result=market_regime(index5,index15,"15",20,5)
    assert result["entries_allowed"] is False
    assert result["reason"]=="MISSING_FIRST_15M_SESSION_CANDLE"

def test_breadth_denominator_includes_unchanged_symbols():
    result=market_regime(*_inputs("up","15",13,7),breadth_observations=25)
    assert result["breadth_observations"]==25
    assert float(result["breadth_pct"])==52.0
    assert result["regime"]=="WEAK_BULLISH"


def test_high_volatility_regime_exposes_specific_block_reasons():
    result = market_regime(*_inputs(vix="26", adv=20, dec=5))
    assert result["regime"] == "HIGH_VOLATILITY"
    assert result["classification_reasons"] == ["INDIA_VIX_AT_OR_ABOVE_25"]
    assert result["block_reasons"] == result["classification_reasons"]


def test_atr_high_volatility_reason_is_explicit_when_vix_is_below_limit(monkeypatch):
    from decimal import Decimal
    import services.market_context as context

    monkeypatch.setattr(context, "atr", lambda *_: [Decimal("1")] * 59 + [Decimal("10")])
    result = market_regime(*_inputs(vix="15", adv=20, dec=5))
    assert result["regime"] == "HIGH_VOLATILITY"
    assert result["classification_reasons"] == ["ATR_PERCENTILE_AT_OR_ABOVE_92"]
    assert result["block_reasons"] == result["classification_reasons"]


def test_time_of_day_rvol_uses_verified_socket_cumulative_volume_without_current_session_prefix():
    from datetime import date, timedelta

    current_stamp = int(datetime(2026, 12, 15, 11, 40, tzinfo=IST).timestamp())
    rows = []
    day = date(2026, 12, 14)
    prior_sessions = []
    while len(prior_sessions) < 20:
        if day.weekday() < 5:
            prior_sessions.append(day)
        day -= timedelta(days=1)

    for session in prior_sessions:
        start = int(datetime(
            session.year, session.month, session.day, 9, 15, tzinfo=IST
        ).timestamp())
        for index in range(75):
            rows.append({
                "timestamp": start + index * 300,
                "volume": "10000",
            })

    # Only the latest current-session 5m candle is present. Earlier live bars
    # may have incomplete 1m attribution; the exact FYERS cumulative session
    # volume from the verified latest 5m bucket is the current-side RVOL input.
    rows.append({"timestamp": current_stamp, "volume": "0"})
    result = time_of_day_relative_volume_diagnostic(
        rows,
        lookback=20,
        current_cumulative_volume=600000,
        current_timestamp=current_stamp,
    )
    assert result["diagnostics"]["status"] == "VALID"
    assert result["diagnostics"]["reference_sessions_valid"] == 20
    assert result["diagnostics"]["current_session"]["source"] == "FYERS_SOCKET_CUMULATIVE_VOLUME"
    assert result["diagnostics"]["current_session"]["timestamp"] == current_stamp
    assert float(result["value"]) == 2.0


def test_time_of_day_rvol_rejects_missing_or_invalid_socket_cumulative_volume():
    current_stamp = int(datetime(2026, 12, 15, 11, 40, tzinfo=IST).timestamp())
    rows = _candles(count=30, interval=300)
    rows.append({"timestamp": current_stamp, "volume": "0"})
    result = time_of_day_relative_volume_diagnostic(
        rows, lookback=20, current_cumulative_volume=0,
        current_timestamp=current_stamp,
    )
    assert result["value"] is None
    assert result["diagnostics"]["reason"] == "INVALID_SOCKET_CUMULATIVE_SESSION_VOLUME"



def test_time_of_day_rvol_excludes_two_known_post_close_rows_from_regular_session_count():
    from datetime import date, timedelta

    current_stamp = int(datetime(2026, 12, 15, 11, 40, tzinfo=IST).timestamp())
    sessions = []
    day = date(2026, 12, 14)
    while len(sessions) < 20:
        if day.weekday() < 5:
            sessions.append(day)
        day -= timedelta(days=1)
    sessions.reverse()
    rows = []
    for session in sessions:
        start = int(datetime(
            session.year, session.month, session.day, 9, 15, tzinfo=IST
        ).timestamp())
        count = 77 if session == sessions[-1] else 75
        for index in range(count):
            rows.append({"timestamp": start + index * 300, "volume": "10000"})
    # The current live 5m candle timestamp must appear exactly once in the
    # supplied snapshot even though cumulative volume is socket-anchored.
    rows.append({"timestamp": current_stamp, "volume": "1000"})
    result = time_of_day_relative_volume_diagnostic(
        rows, lookback=20, current_cumulative_volume=600000,
        current_timestamp=current_stamp,
        expected_sessions=[session.isoformat() for session in sessions],
    )
    assert result["diagnostics"]["status"] == "VALID"
    assert result["diagnostics"]["reference_sessions_valid"] == 20
    accepted = result["diagnostics"]["reference_sessions_rejected"]
    assert accepted == []


def test_time_of_day_rvol_excludes_only_recognized_post_close_bars():
    from datetime import date, timedelta

    current_stamp = int(datetime(2026, 12, 15, 11, 40, tzinfo=IST).timestamp())
    sessions = []
    day = date(2026, 12, 14)
    while len(sessions) < 20:
        if day.weekday() < 5:
            sessions.append(day)
        day -= timedelta(days=1)
    sessions.reverse()
    rows = []
    for session in sessions:
        start = int(datetime(session.year, session.month, session.day, 9, 15, tzinfo=IST).timestamp())
        for index in range(75):
            rows.append({"timestamp": start + index * 300, "volume": "10000"})
        if session == sessions[-1]:
            rows.extend([
                {"timestamp": int(datetime(session.year, session.month, session.day, 15, 30, tzinfo=IST).timestamp()), "volume": "1"},
                {"timestamp": int(datetime(session.year, session.month, session.day, 15, 35, tzinfo=IST).timestamp()), "volume": "1"},
            ])
    rows.append({"timestamp": current_stamp, "volume": "1000"})
    result = time_of_day_relative_volume_diagnostic(
        rows, lookback=20, current_cumulative_volume=600000,
        current_timestamp=current_stamp,
        expected_sessions=[session.isoformat() for session in sessions],
    )
    assert result["diagnostics"]["status"] == "VALID"
    assert result["diagnostics"]["reference_sessions_valid"] == 20
    detail = result["diagnostics"]["reference_sessions_rejected"]
    assert detail == []
    accepted = result["diagnostics"]["reference_sessions_accepted"]
    last_session = next(item for item in accepted if item["session_date"] == sessions[-1].isoformat())
    assert last_session["regular_session_bars"] == 75
    assert last_session["excluded_extended_session_bars"] == 2
    assert len(last_session["excluded_extended_session_timestamps"]) == 2


def test_historical_rvol_accepts_only_the_available_current_session_prefix():
    from datetime import date, timedelta

    rows = []
    session = date(2026, 11, 16)
    reference_days = []
    while len(reference_days) < 20:
        if session.weekday() < 5:
            reference_days.append(session)
        session += timedelta(days=1)
    reference_days.reverse()

    for day in reference_days:
        start = int(datetime(day.year, day.month, day.day, 9, 15, tzinfo=IST).timestamp())
        for index in range(75):
            rows.append({"timestamp": start + index * 300, "volume": "100"})

    current_day = date(2026, 12, 16)
    current_start = int(datetime(
        current_day.year, current_day.month, current_day.day, 9, 15, tzinfo=IST
    ).timestamp())
    for index in range(5):
        rows.append({"timestamp": current_start + index * 300, "volume": "10"})

    strict = time_of_day_relative_volume_diagnostic(rows, lookback=20)
    historical = time_of_day_relative_volume_diagnostic(
        rows, lookback=20, allow_partial_current_session=True
    )

    assert strict["value"] is None
    assert historical["diagnostics"]["status"] == "VALID"
    assert historical["diagnostics"]["current_session"]["observed_bars"] == 5
    assert float(historical["value"]) == 0.1
