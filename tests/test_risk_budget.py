from decimal import Decimal
import time
from services.market_data import canonical_symbol
from services.risk import active_position_stop_risk

def test_active_stop_risk_uses_current_stop_and_be_residual():
    rows=[
      {"status":"OPEN","symbol":"LONG1","side":"LONG","entry_price":"100",
       "stop_loss":"98","initial_stop_loss":"98","quantity":10,"tick_size":"0.05"},
      {"status":"OPEN","symbol":"LONG2","side":"LONG","entry_price":"100",
       "stop_loss":"100","initial_stop_loss":"98","quantity":10,"tick_size":"0.05"},
      {"status":"OPEN","symbol":"SHORT1","side":"SHORT","entry_price":"100",
       "stop_loss":"100","initial_stop_loss":"102","quantity":10,"tick_size":"0.05"},
    ]
    now=time.time()
    quote_rows={canonical_symbol(symbol):{
        "source":"FYERS_DATA_SOCKET","bid":"99.95","ask":"100.05","ltp":"100",
        "volume":1000,"last_trade_timestamp":now,"received_at":now,
    } for symbol in ("LONG1","LONG2","SHORT1")}
    total,issues=active_position_stop_risk(rows,quote_rows=quote_rows)
    # 20 + 7 + 7 base stop-risk rupees, plus estimated exit costs.
    assert total>Decimal("34")
    assert issues==[]

def test_active_stop_risk_fails_closed_when_open_position_stop_is_missing():
    total,issues=active_position_stop_risk([
      {"status":"OPEN","symbol":"BROKEN","side":"LONG","entry_price":"100","quantity":2}
    ])
    assert total==0
    assert issues==["BROKEN"]



def test_risk_engine_does_not_apply_legacy_fixed_stop_distance_cap(monkeypatch):
    from services import risk

    class FakeDB:
        def execute(self, *_args, **_kwargs):
            class Result:
                def fetchone(self):
                    return None
            return Result()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    monkeypatch.setattr(risk, "connect", lambda: FakeDB())
    result = risk.assess_new_entry(
        qty=100,
        entry="100",
        stop="98",
        positions=[],
        equity="100000",
        target_price="106",
        side="LONG",
        daily_stats_override={
            "journal_available": True,
            "realized_net_pnl": Decimal("0"),
            "unrealized_net_pnl": Decimal("0"),
            "losing_trades": 0,
        },
    )
    assert "PHASE_1_STOP_DISTANCE" not in result["reasons"]
    assert "PHASE_1_RISK_PER_TRADE" not in result["reasons"]


def test_gold_dashboard_uses_configured_risk_limits_and_handles_missing_capital(monkeypatch):
    import routers.api as api
    from services import risk as risk_service

    class FakeDB:
        def execute(self, query, *_args, **_kwargs):
            class Result:
                def fetchall(self):
                    return []

                def fetchone(self):
                    return (0,)

                def __iter__(self):
                    return iter([])
            return Result()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    monkeypatch.setattr(api, "connect", lambda: FakeDB())
    monkeypatch.setattr(api, "positions", lambda: [])
    monkeypatch.setattr(risk_service, "active_position_stop_risk",
                        lambda _positions: (Decimal("0"), []))
    monkeypatch.setattr(risk_service, "daily_paper_stats", lambda: {
        "realized_net_pnl": Decimal("0"),
        "losing_trades": 0,
        "journal_available": True,
    })

    monkeypatch.setattr(api, "paper_performance", lambda: {
        "balance": "100000", "capital_configured": True,
    })
    configured = api.gold_dashboard_snapshot()["risk"]
    assert Decimal(configured["global_active_risk_limit"]) == Decimal("4000")
    assert Decimal(configured["daily_loss_limit"]) == Decimal("6000")
    assert configured["capital_configured"] is True

    monkeypatch.setattr(api, "paper_performance", lambda: {
        "balance": None, "capital_configured": False,
    })
    missing = api.gold_dashboard_snapshot()["risk"]
    assert missing["equity"] is None
    assert missing["global_active_risk_limit"] is None
    assert missing["daily_loss_limit"] is None
    assert missing["capital_configured"] is False
    assert missing["risk_data_status"] == "INSUFFICIENT_DATA"
