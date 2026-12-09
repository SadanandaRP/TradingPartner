import json
import sqlite3

import routers.api as api


def _analytics_db(path):
    def connect_test_db():
        db = sqlite3.connect(path, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("""CREATE TABLE IF NOT EXISTS positions(
            position_id TEXT PRIMARY KEY, symbol TEXT, side TEXT, quantity INTEGER,
            entry_price TEXT, initial_stop_loss TEXT, status TEXT, opened_at TEXT,
            closed_at TEXT, net_pnl TEXT, mfe_r TEXT, mae_r TEXT, realised_r TEXT,
            profit_given_back_r TEXT, excursion_json TEXT, strategy_managed INTEGER
        )""")
        db.execute("""CREATE TABLE IF NOT EXISTS journal(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, event_type TEXT, payload TEXT,
            created_at TEXT
        )""")
        return db
    return connect_test_db


def _insert_trade(db, position_id, symbol, pnl, *, strategy=True, status="CLOSED",
                  realised_r="1.0", excursion=None):
    db.execute(
        "INSERT INTO positions(position_id,symbol,side,quantity,entry_price,initial_stop_loss,"
        "status,opened_at,closed_at,net_pnl,mfe_r,mae_r,realised_r,profit_given_back_r,"
        "excursion_json,strategy_managed) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (position_id, symbol, "LONG", 10, "100", "99", status,
         "2026-12-10T04:00:00Z", "2026-12-10T05:00:00Z" if status == "CLOSED" else None,
         pnl, "0", "0", realised_r if status == "CLOSED" else None, "0",
         json.dumps(excursion or {}), int(strategy)),
    )


def _entry_event(db, position_id, module_scores):
    db.execute(
        "INSERT INTO journal(event_type,payload,created_at) VALUES(?,?,?)",
        ("STRATEGY_PAPER_ENTRY", json.dumps({
            "position_id": position_id, "module_scores": module_scores,
            "score": 80, "indicators": {},
        }), "2026-12-10T04:00:00Z"),
    )


def test_quant_analytics_empty_expectancy_and_averages_are_unavailable(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "connect", _analytics_db(tmp_path / "empty.db"))
    result = api.strategy_analytics()
    assert result["trade_count"] == 0
    assert result["expectancy_per_trade"] is None
    assert result["profit_factor"] is None
    assert result["average_win"] is None
    assert result["average_loss"] is None


def test_module_win_rate_denominator_includes_breakeven_and_decimal_metrics(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "connect", _analytics_db(tmp_path / "module.db"))
    with api.connect() as db:
        for position_id, symbol, pnl in (
            ("win", "RELIANCE", "10.10"),
            ("loss", "HDFCBANK", "-5.05"),
            ("flat", "INFY", "0"),
        ):
            _insert_trade(db, position_id, symbol, pnl)
            _entry_event(db, position_id, {"momentum": "70.25"})
        _insert_trade(db, "manual", "TCS", "100", strategy=False)
        _insert_trade(db, "test", "TEST-DEMO", "999")
        _entry_event(db, "test", {"momentum": "99"})
    result = api.strategy_analytics()
    module = result["modules"][0]
    assert result["trade_count"] == 3
    assert result["excluded_trade_count"] == 2
    assert module["samples"] == 3
    assert module["wins"] == 1 and module["losses"] == 1 and module["breakeven"] == 1
    assert module["win_rate"] == 33.33
    assert result["realized_net_pnl"] == 5.05
    assert result["expectancy_per_trade"] == 1.68
    assert result["profit_factor"] == 2.0


def test_excursion_metrics_exclude_unattributed_and_mark_unobserved_as_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "connect", _analytics_db(tmp_path / "excursions.db"))
    with api.connect() as db:
        _insert_trade(db, "measured", "RELIANCE", "10", excursion={
            "observation_count": 1, "last_excursion_at": "2026-12-10T04:30:00+00:00",
            "mfe_r": "2.0", "mae_r": "-0.5",
            "time_in_r_buckets": {"1_TO_2R": 30},
        })
        _entry_event(db, "measured", {"momentum": "80"})
        _insert_trade(db, "unmeasured", "HDFCBANK", "5", excursion={})
        _entry_event(db, "unmeasured", {"momentum": "75"})
        _insert_trade(db, "manual", "TCS", "3", strategy=False,
                      excursion={"observation_count": 1, "last_excursion_at": "2026-12-10T04:30:00+00:00"})
    result = api.trade_excursion_analytics()
    assert result["trade_count"] == 2
    assert result["closed_trade_count"] == 2
    assert result["measured_closed_trade_count"] == 1
    assert result["unmeasured_closed_trade_count"] == 1
    by_id = {row["position_id"]: row for row in result["trades"]}
    assert by_id["measured"]["mfe_r"] == "2.0"
    assert by_id["unmeasured"]["mfe_r"] is None
    assert by_id["unmeasured"]["measured"] is False
    assert result["average_mfe_r"] == 2.0
    assert result["time_in_r_buckets_seconds"] == {"1_TO_2R": 30.0}
