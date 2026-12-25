"""Fail-closed reconciliation primitives for paper and broker position books.

Broker data must be fetched by a separately authenticated broker adapter.
These pure functions compare normalized snapshots and never mutate either book.
"""
from decimal import Decimal, InvalidOperation


def _decimal(value, field):
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"{field}_INVALID") from exc
    if not number.is_finite() or number < 0:
        raise ValueError(f"{field}_INVALID")
    return number


def reconcile_position_books(internal_positions, broker_positions, *, price_tolerance="0.01"):
    """Compare OPEN internal positions with broker net positions by symbol/side/qty/avg price."""
    if not isinstance(internal_positions, list) or not isinstance(broker_positions, list):
        raise ValueError("POSITION_BOOKS_MUST_BE_LISTS")
    tolerance = _decimal(price_tolerance, "PRICE_TOLERANCE")
    if tolerance < 0:
        raise ValueError("PRICE_TOLERANCE_INVALID")

    def index(rows, internal):
        result = {}
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError("POSITION_ROW_MUST_BE_OBJECT")
            symbol = str(row.get("symbol") or "").upper().replace("NSE:", "").replace("-EQ", "")
            if not symbol:
                raise ValueError("POSITION_SYMBOL_MISSING")
            raw_quantity = row.get("quantity")
            if isinstance(raw_quantity, bool):
                raise ValueError("POSITION_QUANTITY_INVALID")
            try:
                numeric_quantity = Decimal(str(raw_quantity))
            except (InvalidOperation, TypeError, ValueError) as exc:
                raise ValueError("POSITION_QUANTITY_INVALID") from exc
            if (not numeric_quantity.is_finite() or numeric_quantity <= 0
                    or numeric_quantity != numeric_quantity.to_integral_value()):
                raise ValueError("POSITION_QUANTITY_INVALID")
            quantity = int(numeric_quantity)
            side = str(row.get("side") or "").upper()
            if side not in {"LONG", "SHORT"}:
                raise ValueError("POSITION_SIDE_INVALID")
            price_key = "entry_price" if internal else "average_price"
            if price_key not in row:
                price_key = "average_price" if internal else "entry_price"
            average = _decimal(row.get(price_key), "AVERAGE_PRICE")
            if average <= 0:
                raise ValueError("AVERAGE_PRICE_INVALID")
            key = (symbol, side)
            if key in result:
                raise ValueError("DUPLICATE_POSITION_KEY:" + symbol + ":" + side)
            result[key] = {"symbol": symbol, "side": side, "quantity": quantity,
                           "average_price": average}
        return result

    internal = index([p for p in internal_positions if p.get("status", "OPEN") == "OPEN"], True)
    broker = index(broker_positions, False)
    mismatches = []
    matched = []
    for key in sorted(set(internal) | set(broker)):
        left, right = internal.get(key), broker.get(key)
        if left is None:
            mismatches.append({"symbol": key[0], "side": key[1], "type": "BROKER_ONLY_POSITION"})
            continue
        if right is None:
            mismatches.append({"symbol": key[0], "side": key[1], "type": "INTERNAL_ONLY_POSITION"})
            continue
        differences = []
        if left["quantity"] != right["quantity"]:
            differences.append("QUANTITY_MISMATCH")
        if abs(left["average_price"] - right["average_price"]) > tolerance:
            differences.append("AVERAGE_PRICE_MISMATCH")
        if differences:
            mismatches.append({"symbol": key[0], "side": key[1], "type": "POSITION_MISMATCH",
                               "differences": differences})
        else:
            matched.append({"symbol": key[0], "side": key[1],
                            "quantity": left["quantity"]})
    return {
        "status": "RECONCILED" if not mismatches else "MISMATCH",
        "matched_count": len(matched), "mismatch_count": len(mismatches),
        "matched": matched, "mismatches": mismatches,
        "entries_allowed": not mismatches,
        "broker_order_placement_enabled": False,
    }
