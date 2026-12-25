from services.execution_policy import evaluate_entry_policy


def test_shared_entry_policy_returns_consistent_order_and_risk_terms(monkeypatch):
    sizing_call = {}
    def capture_sizing(**kwargs):
        sizing_call.update(kwargs)
        return {"quantity": 8, "estimated_stop_risk_rupees":"100", "reason": "OK"}
    monkeypatch.setattr(
        "services.execution_policy.size_quantity_for_risk",
        capture_sizing,
    )
    monkeypatch.setattr(
        "services.execution_policy.round_trip_net_reward_risk",
        lambda **kwargs: {"net_reward_risk": "2.5"},
    )
    result = evaluate_entry_policy(
        signal={"symbol":"RELIANCE","side":"LONG","entry_reference":"100",
                "stop_loss":"98.6","one_r":"1.4","target_price":"102.8","tick_size":"0.05",
                "runway_constraints":{"adr_abs":"20","day_open":"100",
                    "session_high":"100","session_low":"100","spread_pct":"0.001",
                    "atr14":"1.4","pullback_low":"99.3","pullback_high":"100",
                    "obstacles":["120"]}},
        quote={"quote_valid":True,"quote_fresh":True,"source":"FYERS","bid":"100","ask":"100.10",
               "spread_pct":"0.001","ask_top_qty":5,"bid_top_qty":6},
        equity="100000",positions=[],
        active_bar={"volume":10000},sector_map={"RELIANCE":"ENERGY"},
    )
    assert result["approved"] is True
    assert result["quantity"] == 8
    assert sizing_call["risk_pct"] == "2.00"
    assert sizing_call["available_funds"] == 98000
    assert str(sizing_call["leverage_factor"]) == "4.00"
    assert sizing_call["participation_cap_pct"] == 2
    assert result["position_snapshot_count"] == 0
    assert result["available_margin"] == "98000.00"
    assert result["mis_max_leverage"] == "4.00"
    assert result["candidate_margin"] == "200.2"
    assert result["order_terms"]["entry_price"] == "100.10"
    assert result["order_terms"]["one_r"] == "1.50"
    assert result["economics"]["net_reward_risk"] == "2.5"


def test_test_and_demo_positions_do_not_consume_real_entry_slots_or_margin(monkeypatch):
    observed = {}
    monkeypatch.setattr(
        "services.execution_policy.size_quantity_for_risk",
        lambda **kwargs: {"quantity": 8, "estimated_stop_risk_rupees": "100", "reason": None},
    )
    monkeypatch.setattr(
        "services.execution_policy.round_trip_net_reward_risk",
        lambda **kwargs: {"net_reward_risk": "2.5"},
    )
    def capture_active_risk(positions, include_details=True):
        observed["positions"] = positions
        return 0, [], []
    monkeypatch.setattr("services.risk.active_position_stop_risk", capture_active_risk)
    result = evaluate_entry_policy(
        signal={"symbol":"RELIANCE","side":"LONG","entry_reference":"100",
                "stop_loss":"98.6","one_r":"1.4","target_price":"102.8","tick_size":"0.05",
                "runway_constraints":{"adr_abs":"20","day_open":"100",
                    "session_high":"100","session_low":"100","spread_pct":"0.001",
                    "atr14":"1.4","pullback_low":"99.3","pullback_high":"100",
                    "obstacles":["120"]}},
        quote={"quote_valid":True,"quote_fresh":True,"source":"FYERS","bid":"100","ask":"100.10",
               "spread_pct":"0.001","ask_top_qty":5,"bid_top_qty":6},
        equity="100000",
        positions=[
            {"status":"OPEN","symbol":"TEST-RELIANCE","entry_price":"100","quantity":10000,
             "mis_leverage_factor":"4"},
            {"status":"OPEN","symbol":"DEMO-TCS","entry_price":"200","quantity":10000,
             "mis_leverage_factor":"4"},
        ],
        active_bar={"volume":10000},sector_map={"RELIANCE":"ENERGY"},
    )
    assert observed["positions"] == []
    assert result["committed_notional"] == "0"
    assert result["committed_margin"] == "0"
    assert result["available_margin"] == "98000.00"


def test_entry_policy_rejects_position_limit_override_above_or_below_config(monkeypatch):
    from services.paper_risk_config import MAX_OPEN_POSITIONS

    common = dict(
        signal={"symbol":"RELIANCE","side":"LONG","entry_reference":"100",
                "stop_loss":"98.6","one_r":"1.4","target_price":"102.8","tick_size":"0.05",
                "runway_constraints":{"adr_abs":"20","day_open":"100",
                    "session_high":"100","session_low":"100","spread_pct":"0.001",
                    "atr14":"1.4","pullback_low":"99.3","pullback_high":"100",
                    "obstacles":["120"]}},
        quote={"quote_valid":True,"quote_fresh":True,"source":"FYERS","bid":"100","ask":"100.10",
               "spread_pct":"0.001","ask_top_qty":5,"bid_top_qty":6},
        equity="100000", positions=[], active_bar={"volume":10000},
        sector_map={"RELIANCE":"ENERGY"},
    )
    for override in ({1, 2} - {MAX_OPEN_POSITIONS}) | {3, 4}:
        try:
            evaluate_entry_policy(**common, max_open_positions=override)
        except ValueError as exc:
            assert "MAX_OPEN_POSITIONS_MUST_MATCH_CONFIGURED_LIMIT" in str(exc)
        else:
            raise AssertionError(f"position limit override {override} was accepted")
