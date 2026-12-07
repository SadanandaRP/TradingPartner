from decimal import Decimal
from services.risk import active_position_stop_risk

def test_active_stop_risk_uses_current_stop_and_be_residual():
    rows=[
      {"status":"OPEN","symbol":"LONG1","side":"LONG","entry_price":"100",
       "stop_loss":"98","initial_stop_loss":"98","quantity":10},
      {"status":"OPEN","symbol":"LONG2","side":"LONG","entry_price":"100",
       "stop_loss":"100","initial_stop_loss":"98","quantity":10},
      {"status":"OPEN","symbol":"SHORT1","side":"SHORT","entry_price":"100",
       "stop_loss":"100","initial_stop_loss":"102","quantity":10},
    ]
    total,issues=active_position_stop_risk(rows)
    # 20 + 7 + 7 base stop-risk rupees, plus estimated exit costs.
    assert total>Decimal("34")
    assert issues==[]

def test_active_stop_risk_fails_closed_when_open_position_stop_is_missing():
    total,issues=active_position_stop_risk([
      {"status":"OPEN","symbol":"BROKEN","side":"LONG","entry_price":"100","quantity":2}
    ])
    assert total==0
    assert issues==["BROKEN"]
