"""Stage and rollback policy. This policy never enables live broker order placement."""
STAGES={
 "A":{"mode":"HISTORICAL_RESEARCH","max_positions":0,"max_exposure":0,"max_daily_loss_pct":0,"order_types":[]},
 "B":{"mode":"PAPER","max_positions":2,"max_exposure":0,"max_daily_loss_pct":1.5,"order_types":["SIMULATED_MARKET","SIMULATED_LIMIT"]},
 "C":{"mode":"BROKER_APPROVED_CONTROLLED_TEST","max_positions":0,"max_exposure":0,"max_daily_loss_pct":0,"order_types":[]},
 "D":{"mode":"RESTRICTED_LIVE_PILOT_NOT_ENABLED","max_positions":0,"max_exposure":0,"max_daily_loss_pct":0,"order_types":[]},
 "E":{"mode":"CONTROLLED_SCALING_NOT_ENABLED","max_positions":0,"max_exposure":0,"max_daily_loss_pct":0,"order_types":[]},
}
def stage_policy(stage):
    if stage not in STAGES: raise ValueError("Unknown deployment stage")
    return {**STAGES[stage],"live_orders_enabled":False,"automatic_advancement":False}
def rollback_decision(*, reconciliation_complete, journal_valid, data_valid,
                      risk_valid, independent_approval, operator_authorized):
    checks={"reconciliation":reconciliation_complete,"journal":journal_valid,
      "data":data_valid,"risk":risk_valid,"independent_approval":independent_approval,
      "operator":operator_authorized}
    return {"decision":"HOLD" if all(checks.values()) else "ROLLBACK_TO_PAPER_OR_RESEARCH",
      "checks":checks,"live_orders_enabled":False}
