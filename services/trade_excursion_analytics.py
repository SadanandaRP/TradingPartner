"""Trade excursion measurements shared by replay and paper-position monitoring.

R is measured against the original entry-to-initial-stop distance. Net excursion
uses the executable side of the quote and an estimated round-trip cost buffer.
Time buckets are observation-based, not tick-perfect.
"""
from decimal import Decimal, InvalidOperation

R_BUCKETS = (
    ("BELOW_MINUS_1R", None, Decimal("-1")),
    ("MINUS_1_TO_0R", Decimal("-1"), Decimal("0")),
    ("0_TO_1R", Decimal("0"), Decimal("1")),
    ("1_TO_2R", Decimal("1"), Decimal("2")),
    ("2_TO_3R", Decimal("2"), Decimal("3")),
    ("3_TO_5R", Decimal("3"), Decimal("5")),
    ("5R_PLUS", Decimal("5"), None),
)


def dec(value):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("Invalid decimal excursion value")
    if not result.is_finite():
        raise ValueError("Non-finite excursion value")
    return result


def bucket_for_r(value):
    value = dec(value)
    for name, lower, upper in R_BUCKETS:
        if (lower is None or value >= lower) and (upper is None or value < upper):
            return name
    return "5R_PLUS"


def net_r_at_mark(side, entry, mark, one_r, quantity, *, fee_rate="0.0005", fixed_cost="40"):
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    entry, mark, one_r = dec(entry), dec(mark), dec(one_r)
    quantity = int(quantity)
    if entry <= 0 or mark <= 0 or one_r <= 0 or quantity <= 0:
        raise ValueError("Excursion prices, risk and quantity must be positive")
    gross_per_share = mark - entry if side == "LONG" else entry - mark
    friction_per_share = (entry + mark) * dec(fee_rate) + dec(fixed_cost) / Decimal(quantity)
    return (gross_per_share - friction_per_share) / one_r


def update_excursion_state(state, *, side, entry, initial_stop, quantity, mark,
                           observed_at, interval_cap_seconds=60):
    """Return excursion state updated by one executable-price observation."""
    one_r = abs(dec(entry) - dec(initial_stop))
    if one_r <= 0:
        raise ValueError("Initial stop must define a positive 1R distance")
    current_r = net_r_at_mark(side, entry, mark, one_r, quantity)
    previous = dict(state or {})
    mfe = max(dec(previous.get("mfe_r", "0")), current_r, Decimal("0"))
    mae = min(dec(previous.get("mae_r", "0")), current_r, Decimal("0"))
    buckets = dict(previous.get("time_in_r_buckets") or {})
    last_at = previous.get("last_excursion_at")
    last_bucket = previous.get("last_r_bucket")
    if last_at and last_bucket:
        try:
            from datetime import datetime
            elapsed = max(0.0, (datetime.fromisoformat(observed_at) -
                               datetime.fromisoformat(last_at)).total_seconds())
            elapsed = min(elapsed, float(interval_cap_seconds))
            buckets[last_bucket] = round(float(buckets.get(last_bucket, 0.0)) + elapsed, 3)
        except (TypeError, ValueError, OverflowError):
            pass
    return {
        "mfe_r": str(mfe),
        "mae_r": str(mae),
        "last_r": str(current_r),
        "last_r_bucket": bucket_for_r(current_r),
        "time_in_r_buckets": buckets,
        "last_excursion_at": observed_at,
    }


def finalize_excursion_metrics(state, *, realised_net_pnl, one_r, quantity):
    one_r_cash = dec(one_r) * Decimal(int(quantity))
    realised_r = dec(realised_net_pnl) / one_r_cash if one_r_cash > 0 else Decimal("0")
    mfe = dec((state or {}).get("mfe_r", "0"))
    return {
        "mfe_r": str(mfe),
        "mae_r": str(dec((state or {}).get("mae_r", "0"))),
        "realised_r": str(realised_r),
        "profit_given_back_r": str(max(Decimal("0"), mfe - max(Decimal("0"), realised_r))),
        "time_in_r_buckets": dict((state or {}).get("time_in_r_buckets") or {}),
    }
