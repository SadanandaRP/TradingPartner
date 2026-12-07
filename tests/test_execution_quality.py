from decimal import Decimal
import pytest
from execution.execution_quality import Level,walk_book,limit_order_fill,execution_metrics

def test_walk_book_sorts_observed_asks_and_bids_in_best_price_order():
    buy=walk_book("BUY",5,[Level(Decimal("101"),2),Level(Decimal("100"),3)],"100")
    assert buy.filled_quantity==5
    assert buy.average_price==Decimal("100.4")
    sell=walk_book("SELL",5,[Level(Decimal("99"),2),Level(Decimal("100"),3)],"100")
    assert sell.average_price==Decimal("99.6")

def test_limit_order_trade_through_is_side_aware_but_not_queue_fill():
    buy=limit_order_fill(limit_price="100",observed_executions=["99.9"],quantity=2,side="BUY")
    sell=limit_order_fill(limit_price="100",observed_executions=["100.1"],quantity=2,side="SELL")
    assert buy.status==sell.status=="REQUIRES_QUEUE_EVIDENCE"
    assert limit_order_fill(limit_price="100",observed_executions=["100"],quantity=2,side="BUY").status=="UNFILLED_NO_TRADE_THROUGH"

def test_execution_metrics_reject_non_monotonic_timestamps_and_sign_shortfall():
    with pytest.raises(ValueError,match="monotonic order"):
        execution_metrics(decision_ns=10,dispatch_ns=9,ack_ns=11,first_fill_ns=12,
          submitted=1,filled=1,rejected=False,decision_price="100",executed_average="99")
    result=execution_metrics(decision_ns=10,dispatch_ns=20,ack_ns=30,first_fill_ns=40,
      submitted=2,filled=2,rejected=False,decision_price="100",executed_average="99",side="SELL")
    assert Decimal(result["implementation_shortfall_bps"])==Decimal("100")
    assert result["timestamp_clock"]=="MONOTONIC_NS"

def test_execution_fill_ratios_report_filled_and_unfilled_fractions():
    result=execution_metrics(decision_ns=10,dispatch_ns=20,ack_ns=30,first_fill_ns=40,
      submitted=4,filled=1,rejected=False,decision_price="100",executed_average="100",side="BUY")
    assert Decimal(result["partial_fill_ratio"])==Decimal(".25")
    assert Decimal(result["unfilled_ratio"])==Decimal(".75")

def test_execution_quantity_types_must_be_integers():
    with pytest.raises(ValueError,match="quantity"):
        walk_book("BUY",1.5,[Level(Decimal("100"),2)],"100")
    with pytest.raises(ValueError,match="quantities"):
        execution_metrics(decision_ns=1,dispatch_ns=2,ack_ns=3,first_fill_ns=4,
          submitted=2.5,filled=1,rejected=False,decision_price="100",executed_average="100")
