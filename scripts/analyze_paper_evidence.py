#!/usr/bin/env python3
"""Analyze exported TradingPartner paper-trade evidence; never connects to a broker.

Input is an operator-reviewed CSV export. All monetary cost columns must be
actual recorded values in INR, not assumed fee estimates. MFE/MAE and
post_exit_max_r must be calculated from timestamped, executable-side quotes
using the documented observation window.
"""
from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from statistics import mean

REQUIRED = {
    "trade_id", "session_date", "symbol", "side", "regime",
    "strategy_version", "commit_sha", "exit_reason",
    "initial_risk_inr", "gross_pnl_inr", "brokerage_inr",
    "statutory_charges_inr", "slippage_cost_inr",
    "mfe_r", "mae_r", "post_exit_max_r",
}
LOCK_EXITS = {"BREAK_EVEN_STOP", "LOCKED_PROFIT_STOP", "TRAILING_STOP"}


def _number(row: dict[str, str], key: str) -> float:
    raw = row.get(key)
    if raw is None or not raw.strip():
        raise ValueError(f"{key} is required and must be numeric")
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{key} must be numeric") from exc
    if value != value or value in (float("inf"), float("-inf")):
        raise ValueError(f"{key} must be finite")
    return value


def load_trades(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        missing = REQUIRED - set(reader.fieldnames or [])
        if missing:
            raise ValueError("Missing required CSV columns: " + ", ".join(sorted(missing)))
        rows = []
        seen = set()
        for line, raw in enumerate(reader, start=2):
            trade_id = raw["trade_id"].strip()
            if not trade_id or trade_id in seen:
                raise ValueError(f"Line {line}: trade_id must be non-empty and unique")
            seen.add(trade_id)
            if raw["side"].strip().upper() not in {"LONG", "SHORT"}:
                raise ValueError(f"Line {line}: side must be LONG or SHORT")
            row = dict(raw)
            for key in REQUIRED - {"trade_id", "session_date", "symbol", "side",
                                   "regime", "strategy_version", "commit_sha", "exit_reason"}:
                row[key] = _number(raw, key)
            if row["initial_risk_inr"] <= 0:
                raise ValueError(f"Line {line}: initial_risk_inr must be > 0")
            if any(row[k] < 0 for k in ("brokerage_inr", "statutory_charges_inr",
                                        "slippage_cost_inr")):
                raise ValueError(f"Line {line}: costs cannot be negative")
            row["net_pnl_inr"] = (row["gross_pnl_inr"] - row["brokerage_inr"]
                                  - row["statutory_charges_inr"] - row["slippage_cost_inr"])
            row["total_cost_inr"] = (row["brokerage_inr"] + row["statutory_charges_inr"]
                                     + row["slippage_cost_inr"])
            row["net_r"] = row["net_pnl_inr"] / row["initial_risk_inr"]
            row["cost_r"] = row["total_cost_inr"] / row["initial_risk_inr"]
            rows.append(row)
    if not rows:
        raise ValueError("CSV contains no closed paper trades")
    return rows


def analyze(rows: list[dict]) -> dict:
    exits = [r for r in rows if r["exit_reason"].strip().upper() in LOCK_EXITS]
    sessions = sorted({r["session_date"] for r in rows})
    regimes = Counter(r["regime"] for r in rows)
    net_values = [r["net_pnl_inr"] for r in rows]
    risk_values = [r["initial_risk_inr"] for r in rows]
    cost_values = [r["total_cost_inr"] for r in rows]
    result = {
        "trade_count": len(rows),
        "session_dates_with_closed_trades": sessions,
        "closed_trade_session_count": len(sessions),
        "regime_trade_counts": dict(sorted(regimes.items())),
        "gross_pnl_inr": round(sum(r["gross_pnl_inr"] for r in rows), 2),
        "total_brokerage_inr": round(sum(r["brokerage_inr"] for r in rows), 2),
        "total_statutory_charges_inr": round(sum(r["statutory_charges_inr"] for r in rows), 2),
        "total_slippage_cost_inr": round(sum(r["slippage_cost_inr"] for r in rows), 2),
        "total_cost_inr": round(sum(cost_values), 2),
        "net_pnl_inr": round(sum(net_values), 2),
        "mean_net_r": round(mean(r["net_r"] for r in rows), 4),
        "mean_cost_as_pct_of_initial_risk": round(
            100 * sum(cost_values) / sum(risk_values), 2),
        "profit_lock_exit_count": len(exits),
        "profit_lock_exits_later_reaching_2r": sum(
            r["post_exit_max_r"] >= 2.0 for r in exits),
        "profit_lock_exits_later_reaching_3r": sum(
            r["post_exit_max_r"] >= 3.0 for r in exits),
        "profit_lock_exit_mean_mfe_r": round(mean(r["mfe_r"] for r in exits), 4) if exits else None,
        "profit_lock_exit_mean_mae_r": round(mean(r["mae_r"] for r in exits), 4) if exits else None,
        "warning": (
            "Descriptive analysis only. It does not prove causation, statistical edge, "
            "fill realism, or profitability. Post-exit excursion depends on the supplied "
            "observation window and executable-side quote methodology."
        ),
    }
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trades_csv", type=Path)
    parser.add_argument("--out", type=Path, default=Path("artifacts/paper_evidence"))
    args = parser.parse_args()
    report = analyze(load_trades(args.trades_csv))
    args.out.mkdir(parents=True, exist_ok=True)
    json_path = args.out / "paper_evidence_analysis.json"
    md_path = args.out / "paper_evidence_analysis.md"
    json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    lines = [
        "# TradingPartner paper-evidence analysis", "",
        f"- Closed trades: **{report['trade_count']}**",
        f"- Sessions represented by closed trades: **{report['closed_trade_session_count']}**",
        f"- Gross P&L: **₹{report['gross_pnl_inr']:.2f}**",
        f"- Total recorded costs: **₹{report['total_cost_inr']:.2f}**",
        f"- Net P&L: **₹{report['net_pnl_inr']:.2f}**",
        f"- Mean net R: **{report['mean_net_r']:.4f}R**",
        f"- Costs / aggregate initial risk: **{report['mean_cost_as_pct_of_initial_risk']:.2f}%**",
        "", "## Profit-lock exit diagnostics", "",
        f"- Profit-lock / trailing exits: {report['profit_lock_exit_count']}",
        f"- Later reached 2R in observation window: {report['profit_lock_exits_later_reaching_2r']}",
        f"- Later reached 3R in observation window: {report['profit_lock_exits_later_reaching_3r']}",
        "", "## Scope", "", report["warning"], "",
        "Only supplied closed-trade rows are analyzed. Sessions with no closed trades,",
        "market-data continuity, uptime, broker connectivity and release-gate status",
        "must be recorded separately in the session log.",
    ]
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"JSON report: {json_path}")
    print(f"Markdown report: {md_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
