"""Quote/depth-driven PAPER execution metrics. Never sends broker orders."""
from __future__ import annotations
from dataclasses import dataclass
from decimal import Decimal
from typing import Iterable

def D(v):
    if isinstance(v,float): raise ValueError("Use Decimal or decimal strings, never binary floats")
    x=Decimal(str(v))
    if not x.is_finite(): raise ValueError("Non-finite market value")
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
    """Consume observed opposite-side depth conservatively; absent depth means no fill."""
    if side not in {"BUY","SELL"} or quantity<=0: raise ValueError("Invalid side or quantity")
    decision=D(decision_price)
    book=list(levels)
    if not book: return Fill(0,None,quantity,"NO_DEPTH_NO_FILL",None)
    book=book[:max_levels]
    total=0; notional=Decimal(0)
    for level in book:
        price=D(level.price); available=int(level.quantity)
        if price<=0 or available<0: raise ValueError("Invalid L2 level")
        take=min(quantity-total,available)
        if take:
            total+=take; notional+=price*take
        if total==quantity: break
    avg=notional/total if total else None
    if avg is None: slip=None
    else:
        signed=(avg-decision)/decision if side=="BUY" else (decision-avg)/decision
        slip=signed*Decimal(10000)
    return Fill(total,avg,quantity-total,"FILLED" if total==quantity else ("PARTIAL" if total else "NO_LIQUIDITY"),slip)

def limit_order_fill(*, limit_price, observed_executions: Iterable[Decimal], quantity: int) -> Fill:
    """A touched price is not a fill; require observed executable trade-through evidence."""
    limit=D(limit_price)
    executions=[D(x) for x in observed_executions]
    if quantity<=0: raise ValueError("quantity must be positive")
    crossed=any(x < limit for x in executions)
    if not crossed: return Fill(0,None,quantity,"UNFILLED_NO_TRADE_THROUGH",None)
    # Trade-through alone cannot establish queue priority or quantity.
    return Fill(0,None,quantity,"REQUIRES_QUEUE_EVIDENCE",None)

def execution_metrics(*, decision_ns: int, dispatch_ns: int, ack_ns: int|None,
                      first_fill_ns: int|None, submitted: int, filled: int,
                      rejected: bool, decision_price, executed_average) -> dict:
    if submitted<=0 or filled<0 or filled>submitted: raise ValueError("Invalid quantities")
    decision=D(decision_price); executed=D(executed_average) if executed_average is not None else None
    def ms(a,b): return (b-a)/1_000_000 if a is not None and b is not None and b>=a else None
    shortfall=None if executed is None else (executed-decision)/decision*Decimal(10000)
    return {"decision_to_order_ms":ms(decision_ns,dispatch_ns),
      "acknowledgement_ms":ms(dispatch_ns,ack_ns),"fill_latency_ms":ms(dispatch_ns,first_fill_ns),
      "implementation_shortfall_bps":str(shortfall) if shortfall is not None else None,
      "partial_fill_ratio":str(Decimal(submitted-filled)/submitted),
      "rejection_rate_sample":int(bool(rejected)),"filled_quantity":filled,"submitted_quantity":submitted}
