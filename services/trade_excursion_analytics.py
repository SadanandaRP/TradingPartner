"""Trade excursion measurements shared by replay and paper-position monitoring.

R is measured against the original entry-to-initial-stop distance. Net excursion
uses the executable side of the quote and the shared itemised NSE intraday
charge model. Time buckets are observation-based, not tick-perfect.
"""
from decimal import Decimal, InvalidOperation
from services.trading_costs import round_trip_cost_per_share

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


def net_r_at_mark(side, entry, mark, one_r, quantity):
    """Calculate executable net R using itemised NSE round-trip charges."""
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")
    entry, mark, one_r = dec(entry), dec(mark), dec(one_r)
    if entry <= 0 or mark <= 0 or one_r <= 0:
        raise ValueError("Excursion prices and risk must be positive")
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
        raise ValueError("Excursion quantity must be a positive integer")
    gross_per_share = mark - entry if side == "LONG" else entry - mark
    friction_per_share = round_trip_cost_per_share(
        entry_price=entry, exit_price=mark, quantity=quantity, side=side
    )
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
    try:
        prior_observations = int(previous.get("observation_count"))
        if prior_observations < 0:
            prior_observations = 0
    except (TypeError, ValueError, OverflowError):
        prior_observations = 1 if last_at else 0
    return {
        "mfe_r": str(mfe),
        "mae_r": str(mae),
        "observation_count": prior_observations + 1,
        "last_r": str(current_r),
        "last_r_bucket": bucket_for_r(current_r),
        "time_in_r_buckets": buckets,
        "last_excursion_at": observed_at,
    }


def finalize_excursion_metrics(state, *, realised_net_pnl, one_r, quantity):
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
        raise ValueError("Excursion quantity must be a positive integer")
    risk_per_share = dec(one_r)
    if risk_per_share <= 0:
        raise ValueError("Initial risk per share must be positive")
    one_r_cash = risk_per_share * Decimal(quantity)
    realised_r = dec(realised_net_pnl) / one_r_cash
    mfe = dec((state or {}).get("mfe_r", "0"))
    return {
        "mfe_r": str(mfe),
        "mae_r": str(dec((state or {}).get("mae_r", "0"))),
        "realised_r": str(realised_r),
        "profit_given_back_r": str(max(Decimal("0"), mfe - max(Decimal("0"), realised_r))),
        "time_in_r_buckets": dict((state or {}).get("time_in_r_buckets") or {}),
    }
