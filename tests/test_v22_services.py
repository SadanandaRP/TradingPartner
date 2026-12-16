from datetime import datetime, timezone
from decimal import Decimal
from services.quota_governor import Plan, Priority, RestQuotaGovernor, WebSocketHealth
from services.session_guard import session_policy, is_nse_trading_day
from services.strategy_primitives import candle_window_indices, round_to_tick, structural_stop
from services.portfolio_risk_engine import effective_risk_limits, consecutive_loss_multiplier
from services.release_evidence import evaluate_release_gates

def test_quota_and_priority():
    q=RestQuotaGovernor(Plan.PRIME)
    q.daily_used["data"] = 325000
    assert not q.reserve("data",Priority.P2_NEW_ENTRY,now=100)
    assert q.reserve("data",Priority.P0_EXIT_CANCEL,now=100)
def test_429_halts_entries_but_preserves_p0():
    q=RestQuotaGovernor(Plan.PRIME)
    assert not q.on_http_429(True,now=10)["entry_halt"]
    assert q.on_http_429(True,now=10)["entry_halt"]
    assert q.reserve("transactions",Priority.P0_EXIT_CANCEL,now=10)
def test_websocket_staleness():
    ws=WebSocketHealth(2,1); assert ws.subscribe("A") and ws.subscribe("B")
    assert not ws.subscribe("C"); ws.tick(5); assert ws.stale(10.1)
    assert ws.stale(4)  # monotonic regression is a data-health failure
def test_session_clock():
    dt=datetime(2026,12,7,4,15,tzinfo=timezone.utc)
    assert session_policy(dt)["new_entries_allowed_by_clock"]
    assert not is_nse_trading_day(datetime(2026,12,6).date())
def test_strategy_windows_and_stop():
    w=candle_window_indices(10,3,2)
    assert w["impulse"]==[5,6,7] and w["pullback"]==[8,9] and w["trigger"]==[10]
    assert round_to_tick("101.237","0.05","FLOOR")=="101.20"
    assert not structural_stop(side="LONG",entry="100",pullback_low="98.5",pullback_high=None,atr14="1",tick="0.05")["valid"]
def test_risk_phase_and_throttle():
    x=effective_risk_limits("PHASE_1_VALIDATION",{"stop_loss_pct":"0.75"})
    assert x["stop_loss_pct"]==Decimal("0.75")
    assert consecutive_loss_multiplier(3,"20")["halt"]
def test_release_gate_fail_closed():
    r=evaluate_release_gates({"G1":True,"G4":True})
    assert r["status"]=="NOT_APPROVED" and all(x["status"]=="NOT_EVIDENCED" for x in r["gates"])


def test_midday_remains_inside_continuous_entry_window():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    midday = datetime(2026, 12, 7, 12, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    result = session_policy(midday)
    assert result["activity"] == "CONTINUOUS_ENTRY_WINDOW"
    assert result["new_entries_allowed_by_clock"] is True
def test_manual_quality_path_can_omit_strategy_candles_but_not_quote_integrity():
    from monitoring.data_quality import assess_quality
    valid=assess_quality(age_seconds=1,candles_complete=False,candles_required=False)
    invalid=assess_quality(age_seconds=1,candles_complete=False,candles_required=True)
    assert valid["status"]=="VALID"
    assert invalid["status"]=="INVALID"

def test_phase_promotion_requires_explicit_approval_not_equity_alone():
    from services.portfolio_risk_engine import resolve_phase
    assert resolve_phase("5000")=="PHASE_1_VALIDATION"
    assert resolve_phase("5000",phase2_approved=True)=="PHASE_2_TIER_1"
