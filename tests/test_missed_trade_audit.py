from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import services.missed_trade_audit as audit


IST = ZoneInfo("Asia/Kolkata")


def _candle(stamp, price=100):
    return {"timestamp": int(stamp.timestamp()), "open": str(price),
            "high": str(price + 1), "low": str(price - 1),
            "close": str(price + .25), "volume": "1000"}


def test_replay_uses_only_completed_bars_and_latest_available_session(monkeypatch):
    day = datetime(2026, 12, 7, 9, 15, tzinfo=IST)
    previous = datetime(2026, 12, 4, 10, 0, tzinfo=IST)
    daily = [_candle(datetime(2026, 11, 2, 15, 30, tzinfo=IST) + timedelta(days=i), 90 + i)
             for i in range(25)]
    prior_intraday = [_candle(previous + timedelta(minutes=5 * i), 100) for i in range(40)]
    current = [_candle(day + timedelta(minutes=5 * i), 110) for i in range(6)]
    monkeypatch.setattr(audit, "aggregate_15m", lambda rows: [{}] * 30)
    monkeypatch.setattr(audit, "evaluate_setup", lambda *args, **kwargs: {
        "status": "SIGNAL", "symbol": "TCS", "side": "LONG", "score": "80",
        "trigger_bar_timestamp": kwargs["session_candles"][-1]["timestamp"],
        "entry_reference": "110", "stop_loss": "109", "target_price": "112",
        "runway_r": "2",
    })
    now = datetime(2026, 12, 7, 9, 42, tzinfo=IST)
    result = audit.replay_symbol("TCS", daily, prior_intraday + current,
                                 tick_size="0.05", now=now)
    # The 09:40 candle is still forming at 09:42 and must not be evaluated.
    assert result["session_date"] == "2026-12-07"
    assert result["session_bars"] == 5
    assert result["bars_evaluated"] == 1
    assert len(result["potential_setups"]) == 1
    assert result["potential_setups"][0]["trigger_bar_close"].startswith("2026-12-07T09:40")
    assert result["potential_setups"][0]["classification"] == "OUTSIDE_ENTRY_WINDOW"


def test_replay_rejects_invalid_ohlcv_input():
    day = datetime(2026, 12, 7, 9, 15, tzinfo=IST)
    daily = [_candle(datetime(2026, 11, 1, 15, 30, tzinfo=IST) + timedelta(days=i), 90 + i)
             for i in range(25)]
    bad = _candle(day, 100)
    bad["high"] = "1"
    try:
        audit.replay_symbol("TCS", daily, [bad], tick_size="0.05",
                            now=datetime(2026, 12, 7, 10, 0, tzinfo=IST))
    except ValueError as exc:
        assert "INTRADAY_CANDLE_INTEGRITY_FAILED" in str(exc)
    else:
        raise AssertionError("Invalid OHLCV input should fail closed")



def test_replay_records_rejection_reasons_for_each_evaluated_bar(monkeypatch):
    day = datetime(2026, 12, 7, 9, 15, tzinfo=IST)
    previous = datetime(2026, 12, 4, 10, 0, tzinfo=IST)
    daily = [_candle(datetime(2026, 11, 2, 15, 30, tzinfo=IST) + timedelta(days=i), 90 + i)
             for i in range(25)]
    prior_intraday = [_candle(previous + timedelta(minutes=5 * i), 100) for i in range(40)]
    current = [_candle(day + timedelta(minutes=5 * i), 110) for i in range(6)]
    monkeypatch.setattr(audit, "aggregate_15m", lambda rows: [{}] * 30)
    monkeypatch.setattr(audit, "evaluate_setup", lambda *args, **kwargs: {
        "status": "NO_SIGNAL", "reason": "ADX_BELOW_18"})
    result = audit.replay_symbol(
        "TCS", daily, prior_intraday + current, tick_size="0.05",
        now=datetime(2026, 12, 7, 9, 42, tzinfo=IST))
    assert result["bars_evaluated"] == 1
    assert result["decision_reasons"] == {"ADX_BELOW_18": 1}



def test_replay_does_not_substitute_previous_session_when_current_session_is_missing():
    day = datetime(2026, 12, 7, 10, 0, tzinfo=IST)
    previous = datetime(2026, 12, 4, 10, 0, tzinfo=IST)
    daily = [_candle(datetime(2026, 11, 2, 15, 30, tzinfo=IST) + timedelta(days=i), 90 + i)
             for i in range(25)]
    old_session = [_candle(previous + timedelta(minutes=5 * i), 100) for i in range(45)]
    try:
        audit.replay_symbol("TCS", daily, old_session, tick_size="0.05", now=day)
    except ValueError as exc:
        assert "NO_CURRENT_SESSION_5M_CANDLES" in str(exc)
    else:
        raise AssertionError("Audit must not label a prior session as today's missed trades")



def test_scanner_reconciliation_identifies_exact_trigger_bar_decision():
    stamp = int(datetime(2026, 12, 7, 13, 0, tzinfo=IST).timestamp())
    records = [{"evidence_source": "STRATEGY_SCAN_CYCLE",
        "scan_started_at": "2026-12-07T07:35:00+00:00",
        "scan_completed_at": "2026-12-07T07:38:00+00:00",
        "scan_validation_status": "PASS", "market_regime": "SIDEWAYS",
        "outcomes": [{"symbol": "TMCV", "status": "SKIPPED",
            "reason": "NOT_SELECTED_BY_SECTOR_CAP_OR_CANDIDATE_RANKING",
            "scan_observed_bar_timestamp": stamp}]}]
    result = audit.reconcile_scanner_pattern({"symbol": "TMCV", "trigger_bar_timestamp": stamp}, records)
    assert result["status"] == "EXACT_TRIGGER_BAR_DECISION"
    assert result["same_trigger_bar"] is True
    assert result["scanner_status"] == "SKIPPED"
    assert result["scanner_reason"] == "NOT_SELECTED_BY_SECTOR_CAP_OR_CANDIDATE_RANKING"


def test_scanner_reconciliation_reports_missing_historical_records():
    result = audit.reconcile_scanner_pattern({"symbol": "TMCV", "trigger_bar_timestamp": 1796648400}, [])
    assert result["status"] == "NO_HISTORICAL_SCAN_RECORDS"
    assert result["same_trigger_bar"] is False



def test_replay_supplies_point_in_time_tod_rvol_to_strategy(monkeypatch):
    day = datetime(2026, 12, 7, 9, 15, tzinfo=IST)
    previous = datetime(2026, 12, 4, 9, 15, tzinfo=IST)
    daily = [_candle(datetime(2026, 11, 2, 15, 30, tzinfo=IST) + timedelta(days=i), 90 + i)
             for i in range(25)]
    prior_intraday = [_candle(previous + timedelta(minutes=5 * i), 100) for i in range(40)]
    current = [_candle(day + timedelta(minutes=5 * i), 110) for i in range(6)]
    captured = []
    monkeypatch.setattr(audit, "aggregate_15m", lambda rows: [{}] * 30)
    monkeypatch.setattr(audit, "time_of_day_relative_volume", lambda rows, lookback=20: 1.37)
    def evaluate(*args, **kwargs):
        captured.append(kwargs["time_of_day_rvol"])
        return {"status": "NO_SIGNAL", "reason": "ADX_BELOW_18"}
    monkeypatch.setattr(audit, "evaluate_setup", evaluate)
    audit.replay_symbol("TCS", daily, prior_intraday + current, tick_size="0.05",
                        now=datetime(2026, 12, 7, 9, 42, tzinfo=IST))
    assert captured == [1.37]



def test_audit_reuses_prefix_and_aggregates_only_new_three_bar_windows(monkeypatch):
    from services import missed_trade_audit as module
    from services.strategy_engine import aggregate_15m as original

    day = datetime(2026, 12, 7, 9, 15, tzinfo=IST)
    previous = datetime(2026, 12, 4, 9, 15, tzinfo=IST)
    daily = [_candle(datetime(2026, 11, 2, 15, 30, tzinfo=IST) + timedelta(days=i), 90 + i)
             for i in range(25)]
    prior_intraday = [_candle(previous + timedelta(minutes=5 * i), 100) for i in range(40)]
    current = [_candle(day + timedelta(minutes=5 * i), 110) for i in range(6)]
    observed_lengths = []

    def tracked(rows):
        observed_lengths.append(len(rows))
        return original(rows)

    monkeypatch.setattr(module, "aggregate_15m", tracked)
    monkeypatch.setattr(module, "evaluate_setup", lambda *args, **kwargs: {
        "status": "NO_SIGNAL", "reason": "ADX_BELOW_18"})
    module.replay_symbol(
        "TCS", daily, prior_intraday + current, tick_size="0.05",
        now=datetime(2026, 12, 7, 9, 42, tzinfo=IST))

    assert observed_lengths[0] == len(prior_intraday)
    assert all(length <= 3 for length in observed_lengths[1:])
