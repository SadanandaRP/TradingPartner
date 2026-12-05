import csv
from pathlib import Path

import pytest

from scripts.analyze_paper_evidence import analyze, load_trades


FIELDS = [
    "trade_id", "session_date", "symbol", "side", "regime",
    "strategy_version", "commit_sha", "exit_reason", "initial_risk_inr",
    "gross_pnl_inr", "brokerage_inr", "statutory_charges_inr",
    "slippage_cost_inr", "mfe_r", "mae_r", "post_exit_max_r",
]


def write_csv(path: Path, rows, fields=FIELDS):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def row(**overrides):
    data = dict(
        trade_id="T1", session_date="2026-12-07", symbol="RELIANCE",
        side="LONG", regime="BULL_TREND", strategy_version="baseline",
        commit_sha="abc123", exit_reason="BREAK_EVEN_STOP",
        initial_risk_inr="50", gross_pnl_inr="20", brokerage_inr="6",
        statutory_charges_inr="2", slippage_cost_inr="3",
        mfe_r="1.7", mae_r="-0.4", post_exit_max_r="3.2",
    )
    data.update(overrides)
    return data


def test_analyzer_calculates_net_cost_drag_and_profit_lock_reach(tmp_path):
    path = tmp_path / "trades.csv"
    write_csv(path, [row()])
    report = analyze(load_trades(path))
    assert report["net_pnl_inr"] == 9
    assert report["total_cost_inr"] == 11
    assert report["mean_cost_as_pct_of_initial_risk"] == 22
    assert report["profit_lock_exits_later_reaching_2r"] == 1
    assert report["profit_lock_exits_later_reaching_3r"] == 1


def test_duplicate_trade_ids_are_rejected(tmp_path):
    path = tmp_path / "trades.csv"
    write_csv(path, [row(), row()])
    with pytest.raises(ValueError, match="unique"):
        load_trades(path)


def test_missing_required_column_is_rejected(tmp_path):
    path = tmp_path / "trades.csv"
    missing_mfe_row = {key: value for key, value in row().items() if key != "mfe_r"}
    write_csv(path, [missing_mfe_row], fields=[field for field in FIELDS if field != "mfe_r"])
    with pytest.raises(ValueError, match="Missing required"):
        load_trades(path)


def test_negative_cost_is_rejected(tmp_path):
    path = tmp_path / "trades.csv"
    write_csv(path, [row(brokerage_inr="-1")])
    with pytest.raises(ValueError, match="costs cannot be negative"):
        load_trades(path)


def test_blank_required_numeric_value_is_rejected(tmp_path):
    path = tmp_path / "trades.csv"
    write_csv(path, [row(mfe_r="")])
    with pytest.raises(ValueError, match="mfe_r is required"):
        load_trades(path)
