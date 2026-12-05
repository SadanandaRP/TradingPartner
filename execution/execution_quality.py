"""Quote/depth-driven PAPER execution metrics. Never sends broker orders."""
from __future__ import annotations
from dataclasses import dataclass
from decimal import Decimal,InvalidOperation
from typing import Iterable

def D(v):
    if isinstance(v,float) or isinstance(v,bool):raise ValueError("Use Decimal or decimal strings, never binary floats or booleans")
    try:x=Decimal(str(v))
    except (InvalidOperation,TypeError,ValueError) as exc:raise ValueError("Invalid decimal market value") from exc
    if not x.is_finite():raise ValueError("Non-finite market value")
    return x

@dataclass(frozen=True)
class Level:
    price: Decimal
    quantity: int

@dataclass(frozen=True)
class Fill:
    filled_quantity: int
    average_price: Decimal | None
    unfilled_quantity: int
    status: str
    slippage_bps: Decimal | None

def walk_book(side: str, quantity: int, levels: Iterable[Level], decision_price,
              *, max_levels: int=20) -> Fill:
    """Consume observed opposite-side depth in executable price order; absent depth means no fill."""
    if side not in {"BUY","SELL"} or isinstance(quantity,bool) or not isinstance(quantity,int) or quantity<=0:
        raise ValueError("Invalid side or quantity")
    if isinstance(max_levels,bool) or not isinstance(max_levels,int) or max_levels<=0:
        raise ValueError("max_levels must be a positive integer")
    decision=D(decision_price)
    if decision<=0:raise ValueError("decision_price must be positive")
    book=list(levels)
    if not book:return Fill(0,None,quantity,"NO_DEPTH_NO_FILL",None)
    normalized=[]
    for level in book:
        price=D(level.price)
        available=level.quantity
        if isinstance(available,bool) or not isinstance(available,int) or price<=0 or available<0:
            raise ValueError("Invalid L2 level")
        normalized.append(Level(price,available))
    book=sorted(normalized,key=lambda x:x.price,reverse=(side=="SELL"))[:max_levels]
    total=0;notional=Decimal(0)
    for level in book:
        take=min(quantity-total,level.quantity)
        if take:
            total+=take;notional+=level.price*take
        if total==quantity:break
    avg=notional/total if total else None
    if avg is None:slip=None
    else:
        signed=(avg-decision)/decision if side=="BUY" else (decision-avg)/decision
        slip=signed*Decimal(10000)
    return Fill(total,avg,quantity-total,"FILLED" if total==quantity else ("PARTIAL" if total else "NO_LIQUIDITY"),slip)

def limit_order_fill(*, limit_price, observed_executions: Iterable[Decimal], quantity: int,
                     side: str="BUY") -> Fill:
    """A touched price is not a fill; trade-through still requires queue evidence."""
    if side not in {"BUY","SELL"}:raise ValueError("side must be BUY or SELL")
    limit=D(limit_price)
    if limit<=0 or isinstance(quantity,bool) or not isinstance(quantity,int) or quantity<=0:raise ValueError("Invalid limit or quantity")
    executions=[D(x) for x in observed_executions]
    if any(x<=0 for x in executions):raise ValueError("Observed executions must be positive")
    crossed=any(x<limit for x in executions) if side=="BUY" else any(x>limit for x in executions)
    if not crossed:return Fill(0,None,quantity,"UNFILLED_NO_TRADE_THROUGH",None)
    return Fill(0,None,quantity,"REQUIRES_QUEUE_EVIDENCE",None)

def execution_metrics(*, decision_ns: int, dispatch_ns: int, ack_ns: int|None,
                      first_fill_ns: int|None, submitted: int, filled: int,
                      rejected: bool, decision_price, executed_average,side:str="BUY") -> dict:
    if side not in {"BUY","SELL"}:raise ValueError("side must be BUY or SELL")
    if (isinstance(submitted,bool) or not isinstance(submitted,int) or isinstance(filled,bool)
        or not isinstance(filled,int) or submitted<=0 or filled<0 or filled>submitted):
        raise ValueError("Invalid quantities")
    stamps={"decision_ns":decision_ns,"dispatch_ns":dispatch_ns,"ack_ns":ack_ns,"first_fill_ns":first_fill_ns}
    for name,value in stamps.items():
        if value is not None and (isinstance(value,bool) or not isinstance(value,int) or value<0):
            raise ValueError(f"{name} must be a non-negative monotonic nanosecond integer")
    if dispatch_ns<decision_ns or (ack_ns is not None and ack_ns<dispatch_ns) or (
       first_fill_ns is not None and first_fill_ns<dispatch_ns) or (
       ack_ns is not None and first_fill_ns is not None and first_fill_ns<ack_ns):
        raise ValueError("Execution timestamps are out of monotonic order")
    decision=D(decision_price);executed=D(executed_average) if executed_average is not None else None
    if decision<=0 or (executed is not None and executed<=0):raise ValueError("Execution prices must be positive")
    def ms(a,b):return (b-a)/1_000_000 if a is not None and b is not None else None
    shortfall=None if executed is None else (
        (executed-decision)/decision if side=="BUY" else (decision-executed)/decision
    )*Decimal(10000)
    return {"decision_to_order_ms":ms(decision_ns,dispatch_ns),
      "acknowledgement_ms":ms(dispatch_ns,ack_ns),"fill_latency_ms":ms(dispatch_ns,first_fill_ns),
      "implementation_shortfall_bps":str(shortfall) if shortfall is not None else None,
      "partial_fill_ratio":str(Decimal(filled)/submitted),
      "unfilled_ratio":str(Decimal(submitted-filled)/submitted),
      "rejection_rate_sample":int(bool(rejected)),"filled_quantity":filled,"submitted_quantity":submitted,
      "timestamp_clock":"MONOTONIC_NS","timing_valid":True}
