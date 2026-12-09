"""Central fail-closed authority checks for PAPER entries.

Automatic paper mode requires no per-trade owner approval and does not route
broker orders. It is explicitly an uncalibrated research experiment; all
objective market, data-quality, session, clock, journal and kill-switch gates
remain mandatory. Non-automatic entry paths still require verified release
and calibration evidence.
"""
from decimal import Decimal
from datetime import datetime, timezone
from core.database import connect
from monitoring.data_quality import assess_quality
from recovery.kill_switch import entries_blocked
import os
from pathlib import Path
from services.paper_risk_config import RISK_PER_TRADE_PCT, MAX_OPEN_POSITIONS

BLOCKING_RISK={"CALIBRATION_FAILURE","STALE","REQUIRES_REVIEW","DEGRADED"}
BLOCKING_HEALTH={"DEGRADED","SUSPENDED","REVIEW_REQUIRED"}

def authorize_paper_entry(*, quote:dict, strategy_health:str|None=None,
                          risk_model_status:str="INSUFFICIENT_DATA",
                          phase:str="PHASE_1_VALIDATION",
                          instrument_valid:bool=False,
                          candles_complete:bool=False,
                          now:datetime|None=None,
                          entry_kind:str="STRATEGY",candles_required:bool=True,automatic_paper_mode:bool=False) -> dict:
    """Return explicit, auditable gate decisions for a proposed paper entry."""
    if entry_kind not in {"STRATEGY","MANUAL"}:raise ValueError("entry_kind must be STRATEGY or MANUAL")
    health_decision=None
    if entry_kind=="STRATEGY" and strategy_health is None and not automatic_paper_mode:
        from monitoring.runtime import current_strategy_health
        health_decision=current_strategy_health()
        strategy_health=health_decision["strategy_health"]
    # A status label alone is not authorization: the detector must explicitly
    # allow entries after meeting its minimum sample and telemetry requirements.
    health_entries_allowed=(automatic_paper_mode or entry_kind=="MANUAL" or bool(health_decision and health_decision.get("entries_allowed")))
    if entry_kind=="MANUAL":strategy_health="MANUAL_OPERATOR_ENTRY"
    from services.market_data import canonical_symbol
    quote_symbol=quote.get("symbol")
    source_valid=(quote.get("source")=="FYERS" and isinstance(quote_symbol,str)
                  and quote.get("fyers_symbol")==canonical_symbol(quote_symbol))
    age=quote.get("last_trade_age_seconds",quote.get("quote_age_seconds"))
    spread=quote.get("spread_pct")
    quality=assess_quality(
        age_seconds=age,max_age_seconds=15,
        timestamp_consistent=age is not None and age>=0,
        spread_valid=spread is not None and Decimal(str(spread))>=0 and Decimal(str(spread))<=Decimal("0.08"),
        volume_valid=int(quote.get("volume") or 0)>0,
        instrument_valid=instrument_valid,candles_complete=candles_complete,candles_required=candles_required)
    with connect() as db:
        frozen=entries_blocked(db)
        # Signed evidence is checked on every final authorization attempt.
        # It is necessary but not sufficient: the portfolio FHS engine and
        # independent release path are not yet connected.
        if automatic_paper_mode:
            calibration_evidence = {"valid": False, "status": "BYPASSED_FOR_AUTOMATIC_PAPER_MODE",
                "reason": "Personal-use experiment; not a calibrated production release."}
            paper_release = {"valid": False, "status": "BYPASSED_FOR_AUTOMATIC_PAPER_MODE",
                "reason": "Personal-use experiment; not a production release."}
        else:
            from risk.calibration_registry import get_active_evidence
            evidence_root = Path(os.getenv("RISK_CALIBRATION_EVIDENCE_ROOT", "data/risk_evidence"))
            calibration_evidence = get_active_evidence(
                db, evidence_root=evidence_root if evidence_root.is_dir() else None
            )
            from release.paper_release_registry import get_active_paper_release
            paper_release_root = Path(os.getenv("PAPER_RELEASE_EVIDENCE_ROOT", "data/paper_release_evidence"))
            paper_release = get_active_paper_release(
                db,
                evidence_root=paper_release_root if paper_release_root.is_dir() else None,
                calibration_evidence=calibration_evidence,
            )
    # Recheck the exchange calendar and entry window at the final authorization
    # point: a scan can finish after its original entry window has closed.
    from services.market_session import market_session_status
    from services.clock_health import get_clock_health
    from core.journal import verify_chain
    clock=get_clock_health()
    session=market_session_status(now or datetime.now(timezone.utc),clock_report=clock)
    journal=verify_chain()
    journal_ok=journal.get("valid") is True
    clock_ok=clock.get("status")=="VALID"
    session_ok=bool(session.get("calendar_verified") and session.get("is_trading_day")
                    and session.get("entry_window_allowed_by_clock"))
    bid_depth=quote.get("bid_depth_qty")
    ask_depth=quote.get("ask_depth_qty")
    bid_top=quote.get("bid_top_qty");ask_top=quote.get("ask_top_qty")
    depth_valid=(quote.get("depth_valid") is True and quote.get("depth_source")=="FYERS_DEPTH"
                 and isinstance(bid_depth,int) and not isinstance(bid_depth,bool) and bid_depth>0
                 and isinstance(ask_depth,int) and not isinstance(ask_depth,bool) and ask_depth>0
                 and isinstance(bid_top,int) and not isinstance(bid_top,bool) and bid_top>0
                 and isinstance(ask_top,int) and not isinstance(ask_top,bool) and ask_top>0)
    # A status string supplied by a caller is not calibration evidence. Until
    # the licensed 1,600-session FHS / independently reviewed Phase-1 fallback
    # evidence is wired to a trusted registry, risk remains INSUFFICIENT_DATA.
    portfolio_risk_assessment = calibration_evidence.get("portfolio_risk_assessment") or {}
    portfolio_risk_passed = (
        calibration_evidence.get("valid") is True
        and portfolio_risk_assessment.get("passed") is True
        and portfolio_risk_assessment.get("new_entries_allowed") is False
    )
    paper_release_passed = paper_release.get("valid") is True
    risk_model_passed = automatic_paper_mode or (portfolio_risk_passed and paper_release_passed)
    verified_risk_status = "AUTOMATIC_PAPER_NOT_CALIBRATED" if automatic_paper_mode else ("VALID" if risk_model_passed else (
        "REQUIRES_REVIEW" if portfolio_risk_passed else "INSUFFICIENT_DATA"
    ))
    risk_status_reason = (
        "AUTOMATIC_PAPER_NOT_CALIBRATED" if automatic_paper_mode else (None if risk_model_passed else
        ("INDEPENDENT_PAPER_RELEASE_APPROVAL_REQUIRED" if portfolio_risk_passed
         else ("RISK_MODEL_STATUS_NOT_BACKED_BY_VERIFIED_CALIBRATION"
               if risk_model_status == "VALID" else "NO_VERIFIED_FHS_OR_PHASE_1_FALLBACK")))
    )
    gates={
        "market_data_source":{"status":"FYERS_READ_ONLY" if source_valid else "UNTRUSTED_OR_MISSING_SOURCE",
            "passed":source_valid,"reason":None if source_valid else "Entries require a quote from the authenticated FYERS read-only adapter for the same instrument."},
        "execution_depth":{"status":"VALID" if depth_valid else "NO_VERIFIED_L2_DEPTH",
            "passed":depth_valid,"reason":None if depth_valid else "Conservative paper fills require observed bid/ask depth; top-of-book alone is insufficient."},
        "data_quality":{"status":quality["status"],"passed":quality["status"]=="VALID","reasons":quality.get("reasons",[])},
        "kill_switch":{"status":"BLOCKED" if frozen else "CLEAR","passed":not frozen},
        "strategy_health":{"status":"AUTOMATIC_PAPER_MODE" if automatic_paper_mode else strategy_health,"passed":automatic_paper_mode or (entry_kind=="MANUAL" and health_entries_allowed) or (strategy_health=="HEALTHY" and health_entries_allowed),
            "reason":None if strategy_health=="HEALTHY" and health_entries_allowed else
                (health_decision or {}).get("reason","NO_VERIFIED_HEALTH_AUTHORIZATION")},
        "calibration_evidence":{"status":calibration_evidence.get("status", "INSUFFICIENT_DATA"),
            "passed":automatic_paper_mode or calibration_evidence.get("valid") is True,
            "evidence_id":calibration_evidence.get("evidence_id"),
            "evidence_hash":calibration_evidence.get("evidence_hash"),
            "reviewer_id":calibration_evidence.get("reviewer_id"),
            "reason":calibration_evidence.get("reason")},
        "portfolio_risk_engine":{"status":portfolio_risk_assessment.get("status", "INSUFFICIENT_DATA"),
            "passed":automatic_paper_mode or portfolio_risk_passed,
            "assessment":portfolio_risk_assessment or None,
            "reason":None if portfolio_risk_passed else "FHS_METRICS_OR_SIGNED_EVIDENCE_NOT_AVAILABLE"},
        "paper_release_approval":{"status":paper_release.get("status", "NOT_APPROVED"),
            "passed":automatic_paper_mode or paper_release_passed,
            "release_id":paper_release.get("release_id"),
            "reviewer_id":paper_release.get("reviewer_id"),
            "reason":paper_release.get("reason")},
        "risk_model":{"status":verified_risk_status,
            "caller_reported_status":risk_model_status,
            "passed":risk_model_passed,"exposure_increase_allowed":False,
            "reason":risk_status_reason},
        "exchange_session":{"status":session.get("status"),"session_date":session.get("session_date"),"passed":session_ok,
            "reason":None if session_ok else session.get("reason","ENTRY_WINDOW_OR_CALENDAR_NOT_VALID")},
        "clock_sync":{"status":clock.get("status"),"passed":clock_ok,
            "reason":None if clock_ok else clock.get("reason","DUAL_NTP_SYNC_NOT_VERIFIED")},
        "journal_integrity":{"status":"VALID" if journal_ok else "INVALID","passed":journal_ok,
            "reason":None if journal_ok else journal.get("reason","JOURNAL_CHAIN_INVALID")},
        "operating_phase":{"status":phase,"passed":phase=="PHASE_1_VALIDATION"},
        "automatic_paper_mode":{"status":"ENABLED" if automatic_paper_mode else "DISABLED","passed":automatic_paper_mode,"reason":"Automatic paper execution is enabled; this remains an uncalibrated research experiment, not a production-readiness approval." if automatic_paper_mode else "AUTOMATIC_PAPER_MODE_NOT_ENABLED"},
    }
    failures=[name for name,gate in gates.items() if not gate["passed"]]
    return {"authorized":not failures,"status":("AUTOMATIC_PAPER_EXPERIMENT" if automatic_paper_mode else "AUTHORIZED_PHASE_1_PAPER") if not failures else "BLOCKED",
        "gates":gates,"failed_gates":failures,"clock_health":clock,
        "risk_cap_pct":str(RISK_PER_TRADE_PCT) if not failures else "0",
        "max_positions":MAX_OPEN_POSITIONS if not failures else 0,
        "mode":"AUTOMATIC_PAPER_EXPERIMENT" if automatic_paper_mode and not failures else "GOVERNED_PAPER",
        "live_orders_enabled":False,"broker_data_access":"FYERS_READ_ONLY","entry_kind":entry_kind}
