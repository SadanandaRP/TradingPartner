from __future__ import annotations

import pytest

import launch_pc_app
from services.portfolio_risk_engine import (
    PHASES, consecutive_loss_multiplier, effective_risk_limits,
    evaluate_fhs_risk_evidence, resolve_phase,
)


@pytest.mark.parametrize("equity,expected", [
    ("0", "PHASE_2_TIER_1"),
    ("24999.99", "PHASE_2_TIER_1"),
    ("25000", "PHASE_2_TIER_2"),
    ("74999.99", "PHASE_2_TIER_2"),
    ("75000", "PHASE_2_TIER_3"),
    ("199999.99", "PHASE_2_TIER_3"),
    ("200000", "PHASE_2_TIER_4"),
])
def test_phase_tiers_require_approval_and_follow_equity_boundaries(equity, expected):
    assert resolve_phase(equity) == "PHASE_1_VALIDATION"
    assert resolve_phase(equity, phase2_approved=True) == expected


def test_portfolio_risk_limit_validation_and_account_caps():
    with pytest.raises(ValueError):
        resolve_phase("-1", phase2_approved=True)
    with pytest.raises(ValueError):
        effective_risk_limits("UNKNOWN")
    limits = effective_risk_limits("PHASE_1_VALIDATION", {
        "stop_loss_pct": "0.75", "max_slots": 1
    })
    assert limits["stop_loss_pct"].__str__() == "0.75"
    assert limits["max_slots"] == 1
    assert effective_risk_limits("PHASE_2_TIER_4")["max_slots"] == 4


@pytest.mark.parametrize("losses,atr,expected", [
    (0, "20", "1.00"), (1, "80", "1.00"),
    (2, "80", "0.50"), (2, "81", "0.3750"),
    (0, "81", "0.7500"),
])
def test_consecutive_loss_multipliers(losses, atr, expected):
    result = consecutive_loss_multiplier(losses, atr)
    assert result["multiplier"] == expected
    assert result["halt"] is False


def test_consecutive_loss_halt_and_invalid_inputs():
    assert consecutive_loss_multiplier(3, "10") == {
        "multiplier": "0", "halt": True, "reason": "THREE_CONSECUTIVE_LOSSES"
    }
    with pytest.raises(ValueError):
        consecutive_loss_multiplier(-1, "10")


def test_fhs_evidence_status_failures_limits_and_pass_remains_review_only():
    assert evaluate_fhs_risk_evidence(tail_metrics={}, holdout_diagnostics={})["reason"] == "FHS_TAIL_METRICS_NOT_AVAILABLE"
    assert evaluate_fhs_risk_evidence(
        tail_metrics={"status": "RESEARCH_ONLY"},
        holdout_diagnostics={"status": "INVALID"},
    )["reason"] == "HOLDOUT_DIAGNOSTICS_NOT_REVIEWABLE"
    base = {"status": "RESEARCH_ONLY", "var_pct": "0.5", "es_pct": "0.7"}
    holdout = {"status": "REQUIRES_REVIEW", "kupiec_95pct_pass": True}
    passed = evaluate_fhs_risk_evidence(tail_metrics=base, holdout_diagnostics=holdout)
    assert passed["passed"] is True
    assert passed["new_entries_allowed"] is False
    assert passed["status"] == "REQUIRES_REVIEW"
    var_fail = evaluate_fhs_risk_evidence(
        tail_metrics={**base, "var_pct": "2"},
        holdout_diagnostics=holdout,
    )
    assert var_fail["var_pass"] is False and var_fail["passed"] is False
    es_fail = evaluate_fhs_risk_evidence(
        tail_metrics={**base, "es_pct": "2"},
        holdout_diagnostics=holdout,
    )
    assert es_fail["es_pass"] is False and es_fail["passed"] is False
    holdout_fail = evaluate_fhs_risk_evidence(
        tail_metrics=base,
        holdout_diagnostics={"status": "REQUIRES_REVIEW", "kupiec_95pct_pass": False},
    )
    assert holdout_fail["passed"] is False
    with pytest.raises(ValueError, match="unknown phase"):
        evaluate_fhs_risk_evidence(tail_metrics=base, holdout_diagnostics=holdout, phase="BAD")
    with pytest.raises(ValueError, match="required"):
        evaluate_fhs_risk_evidence(tail_metrics=None, holdout_diagnostics=holdout)
    for invalid in ("NaN", "Infinity", "-1"):
        with pytest.raises(ValueError):
            evaluate_fhs_risk_evidence(
                tail_metrics={**base, "var_pct": invalid},
                holdout_diagnostics=holdout,
            )


def test_launcher_wait_for_server_success_exit_and_timeout(monkeypatch):
    class Response:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *args): return False

    class Running:
        def poll(self): return None

    monkeypatch.setattr(launch_pc_app.urllib.request, "urlopen", lambda *a, **k: Response())
    assert launch_pc_app.wait_for_server(Running(), timeout_seconds=1) is True

    class Exited:
        def poll(self): return 2

    with pytest.raises(RuntimeError, match="exited"):
        launch_pc_app.wait_for_server(Exited(), timeout_seconds=1)

    monkeypatch.setattr(launch_pc_app.time, "monotonic", lambda: 10)
    with pytest.raises(TimeoutError):
        launch_pc_app.wait_for_server(Running(), timeout_seconds=0)


def test_launcher_main_uses_manual_oauth_browser_and_graceful_keyboard_interrupt(monkeypatch):
    events = []
    class Process:
        def wait(self, timeout=None):
            events.append(("wait", timeout))
            if timeout is None:
                raise KeyboardInterrupt()
        def kill(self): events.append(("kill",))
        def poll(self): return None

    monkeypatch.setattr(launch_pc_app.subprocess, "Popen", lambda *a, **k: Process())
    monkeypatch.setattr(launch_pc_app, "wait_for_server", lambda process: True)
    monkeypatch.setenv("FYERS_APP_ID", "test-app-id")
    monkeypatch.setenv("FYERS_APP_SECRET", "test-secret")
    monkeypatch.setattr(launch_pc_app.webbrowser, "open", lambda url: events.append(("browser", url)))
    launch_pc_app.main()
    assert ("browser", launch_pc_app.FYERS_LOGIN_URL) in events
    assert ("wait", 12) in events
    assert ("kill",) not in events


def test_launcher_main_dashboard_without_credentials_and_error_cleanup(monkeypatch):
    events = []
    class Process:
        def __init__(self): self.terminated = False
        def poll(self): return None if not self.terminated else 1
        def terminate(self): self.terminated = True; events.append("terminate")
        def kill(self): self.terminated = True; events.append("kill")
        def wait(self, timeout=None): events.append(("wait", timeout))

    process = Process()
    monkeypatch.setattr(launch_pc_app.subprocess, "Popen", lambda *a, **k: process)
    monkeypatch.setattr(launch_pc_app, "wait_for_server", lambda p: True)
    monkeypatch.delenv("FYERS_APP_ID", raising=False)
    monkeypatch.delenv("FYERS_APP_SECRET", raising=False)
    monkeypatch.setattr(launch_pc_app.webbrowser, "open", lambda url: events.append(url))
    monkeypatch.setattr(process, "wait", lambda: None)
    launch_pc_app.main()
    assert launch_pc_app.DASHBOARD_URL in events

    process = Process()
    monkeypatch.setattr(launch_pc_app.subprocess, "Popen", lambda *a, **k: process)
    monkeypatch.setattr(launch_pc_app, "wait_for_server", lambda p: (_ for _ in ()).throw(ValueError("startup")))
    with pytest.raises(ValueError, match="startup"):
        launch_pc_app.main()
    assert process.terminated is True
    assert "kill" in events
