"""Run the TradingPartner paper-readiness regression and safety preflight.

This runner never logs in to FYERS, never sends broker orders, never creates
paper trades, and never changes strategy configuration.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path


def _check(name: str, passed: bool, detail: str) -> dict:
    return {"name": name, "status": "PASS" if passed else "FAIL", "detail": detail}


def _ensure_project_root_on_path(root: Path) -> None:
    """Make project packages importable when this file is run as a script."""
    project_root = str(root.resolve())
    if project_root not in sys.path:
        sys.path.insert(0, project_root)


def environment_checks(root: Path) -> list[dict]:
    # Running `python scripts/paper_readiness.py` puts scripts/, not the
    # repository root, at sys.path[0]. Add the root before importing core.
    _ensure_project_root_on_path(root)

    # Load local settings without printing or serializing credentials.
    try:
        from dotenv import load_dotenv
        load_dotenv(root / ".env", override=False)
    except ImportError:
        pass

    try:
        from core.config import Settings
        settings = Settings()
        settings.validate()
        config_ok = (
            settings.app_env == "LOCAL_DEV_ONLY"
            and settings.paper_only is True
            and settings.live_orders_enabled is False
            and settings.host in {"127.0.0.1", "localhost"}
        )
        config_detail = (
            "LOCAL_DEV_ONLY, PAPER_ONLY, loopback binding and hard-disabled live orders validated."
            if config_ok else "Application configuration is outside the required paper-only boundary."
        )
    except Exception as exc:
        config_ok = False
        config_detail = f"Configuration validation failed: {type(exc).__name__}: {exc}"

    required = [
        "tests", "risk/calibration_registry.py", "risk/fhs_validation.py",
        "services/portfolio_risk_engine.py", "monitoring/market_data_audit.py",
        "tests/test_calibration_registry.py", "tests/test_fhs_risk_engine_bridge.py",
        "tests/test_market_data_audit.py", "release/paper_release_registry.py",
        "tests/test_paper_release_registry.py", "services/paper_broker.py", "services/market_data.py",
        "services/market_session.py", "services/clock_health.py",
        "core/journal.py", "monitoring/paper_session_evidence.py",
        "tests/test_paper_session_evidence.py", "docs/PAPER_TRADING_VALIDATION.md",
        "scripts/prepare_paper_release_package.py", "docs/PAPER_RELEASE_PACKAGE_TEMPLATE.md",
    ]
    missing = [item for item in required if not (root / item).exists()]
    live_flag = os.environ.get("LIVE_ORDER_PLACEMENT_ENABLED", "false").lower()
    return [
        _check("paper_only_configuration", config_ok, config_detail),
        _check(
            "required_validation_components", not missing,
            "Required tests and safety components exist." if not missing
            else "Missing: " + ", ".join(missing),
        ),
        _check(
            "live_order_safety_boundary", live_flag not in {"1", "true", "yes", "on"},
            "No live-order enable flag is active in the runner environment.",
        ),
    ]


def junit_counts(path: Path) -> dict:
    if not path.is_file():
        return {"available": False, "tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    root = ET.parse(path).getroot()
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    totals = {"available": True, "tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    for suite in suites:
        for key in ("tests", "failures", "errors", "skipped"):
            totals[key] += int(suite.attrib.get(key, "0"))
    return totals


def write_reports(report: dict, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "paper_readiness_report.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    lines = [
        "# TradingPartner Paper-Readiness Automation", "",
        f"- Overall: **{report['status']}**",
        f"- Generated: {report['generated_at']}",
        f"- Commit: `{report['commit']}`",
        f"- Python: {report['python']}", "",
        "## Safety and repository preflight", "",
        "| Check | Status | Detail |",
        "|---|---|---|",
    ]
    for item in report["checks"]:
        lines.append(f"| {item['name']} | **{item['status']}** | {item['detail']} |")
    t = report["pytest"]
    lines += [
        "", "## Automated test suite", "",
        f"- Exit code: {report['pytest_exit_code']}",
        f"- Tests: {t['tests']}", f"- Failures: {t['failures']}",
        f"- Errors: {t['errors']}", f"- Skipped: {t['skipped']}", "",
        "## Scope and safety", "",
        "This run executes repository tests and local configuration checks only.",
        "Operational readiness remains NOT_VERIFIED until signed calibration, independent paper-release approval, live FYERS session evidence and end-to-end paper fills are verified.",
        "It does not authenticate with FYERS, query live market data, create paper trades, or place broker orders.",
        "A PASS is not evidence of profitability, full-session stability, broker authorization, or approval for unattended operation.",
        "Strategy parameters are not modified by this runner.", "",
    ]
    (output_dir / "paper_readiness_report.md").write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report-dir", default="artifacts", help="Directory for JSON and Markdown reports")
    parser.add_argument("--skip-tests", action="store_true", help="Preflight only; test suite will be reported as not run")
    parser.add_argument(
        "--reuse-pytest-report", action="store_true",
        help="Reuse the JUnit report generated by the immediately preceding CI test step.",
    )
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[1]
    output_dir = (root / args.report_dir).resolve()
    junit_path = output_dir / "pytest-junit.xml"
    checks = environment_checks(root)
    pytest_exit = None
    if args.reuse_pytest_report:
        # The workflow's immediately preceding automated-test step already ran
        # the full suite. Reuse its JUnit evidence instead of running the same
        # suite a second time under a broader, slower coverage configuration.
        counts = junit_counts(junit_path)
        pytest_exit = 0 if (
            counts["available"] and counts["failures"] == 0 and counts["errors"] == 0
        ) else 1
    elif not args.skip_tests:
        output_dir.mkdir(parents=True, exist_ok=True)
        command = [
            sys.executable, "-m", "pytest", "-q", f"--junitxml={junit_path}",
            "--cov=.", "--cov-branch", "--cov-report=term-missing",
            f"--cov-report=xml:{output_dir / 'coverage.xml'}",
            "--cov-config=.coveragerc",
        ]
        print("Running full TradingPartner test suite...")
        pytest_exit = subprocess.run(command, cwd=root, check=False).returncode
        counts = junit_counts(junit_path)
    else:
        counts = {
            "available": False, "tests": 0, "failures": 0, "errors": 0, "skipped": 0
        }
    tests_ok = (
        not args.skip_tests and pytest_exit == 0 and counts["available"]
        and counts["failures"] == 0 and counts["errors"] == 0
    )
    checks.append(_check(
        "full_pytest_suite", tests_ok,
        "Full test suite passed." if tests_ok else "Not run or failed; inspect pytest output and JUnit report.",
    ))

    commit = "unknown"
    try:
        commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=root, capture_output=True,
            text=True, check=True,
        ).stdout.strip()
    except Exception:
        pass

    report = {
        "status": "PASS" if all(c["status"] == "PASS" for c in checks) else "FAIL",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "commit": commit, "python": platform.python_version(),
        "checks": checks, "pytest": counts, "pytest_exit_code": pytest_exit,
        "live_orders_enabled": False, "fyers_contacted": False,
        "paper_trades_created": False, "strategy_configuration_changed": False,
        "operational_readiness": "NOT_VERIFIED",
        "operational_gates": {
            "signed_calibration_evidence": "NOT_VERIFIED",
            "independent_paper_release": "NOT_APPROVED",
            "live_fyers_market_session": "NOT_RUN_BY_OFFLINE_CI",
            "full_nse_session_soak": "NOT_RUN_BY_OFFLINE_CI",
            "end_to_end_fyers_paper_fill": "NOT_RUN_BY_OFFLINE_CI",
            "unattended_restart_and_recovery": "NOT_RUN_BY_OFFLINE_CI",
            "daily_session_evidence_collection": "NOT_RUN_BY_OFFLINE_CI",
        },
    }
    write_reports(report, output_dir)
    print(f"\nPAPER READINESS AUTOMATION: {report['status']}")
    print(f"Markdown report: {output_dir / 'paper_readiness_report.md'}")
    print(f"JSON report:     {output_dir / 'paper_readiness_report.json'}")
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
