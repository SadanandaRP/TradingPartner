from services.execution_policy import evaluate_entry_policy


def test_shared_entry_policy_returns_consistent_order_and_risk_terms(monkeypatch):
    sizing_call = {}
    def capture_sizing(**kwargs):
        sizing_call.update(kwargs)
        return {"quantity": 8, "reason": "OK"}
    monkeypatch.setattr(
        "services.execution_policy.size_quantity_for_risk",
        capture_sizing,
    )
    monkeypatch.setattr(
        "services.execution_policy.round_trip_net_reward_risk",
        lambda **kwargs: {"net_reward_risk": "2.5"},
    )
    monkeypatch.setattr(
        "services.execution_policy.build_portfolio_liquidity_book",
        lambda positions, candidate: [],
    )
    monkeypatch.setattr(
        "services.execution_policy.build_pairwise_correlation_matrix",
        lambda symbols: {},
    )
    monkeypatch.setattr(
        "services.execution_policy.assess_new_entry",
        lambda *args, **kwargs: {"approved": True, "reasons": []},
    )
    result = evaluate_entry_policy(
        signal={"symbol":"RELIANCE","side":"LONG","entry_reference":"100",
                "stop_loss":"98","one_r":"2","target_price":"104","tick_size":"0.05"},
        quote={"entry_eligible":True,"source":"FYERS","bid":"100","ask":"100.10",
               "spread_pct":"0.001","ask_top_qty":5,"bid_top_qty":6},
        equity="100000",positions=[],
        active_bar={"volume":10000},sector_map={"RELIANCE":"ENERGY"},
    )
    assert result["approved"] is True
    assert result["quantity"] == 5
    assert sizing_call["available_funds"] == 49000
    assert sizing_call["participation_cap_pct"] == 2
    assert sizing_call["max_quantity"] == 1000
    assert result["candidate_cash_limit"] == "49000.00"
    assert result["order_terms"]["entry_price"] == "100.10"
    assert result["order_terms"]["one_r"] == "2.10"
    assert result["economics"]["net_reward_risk"] == "2.5"
