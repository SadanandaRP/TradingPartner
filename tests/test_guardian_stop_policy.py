from decimal import Decimal
import pytest

from services.paper_guardian import fixed_percentage_stop


def test_two_percent_long_and_short_protective_stops():
    assert fixed_percentage_stop("1000", None, "LONG") == Decimal("980.00")
    assert fixed_percentage_stop("1000", None, "SHORT") == Decimal("1020.00")


def test_tick_rounding_never_exceeds_two_percent_loss():
    long_stop = fixed_percentage_stop("100.03", "0.05", "LONG")
    short_stop = fixed_percentage_stop("100.03", "0.05", "SHORT")
    assert long_stop == Decimal("98.05")
    assert short_stop == Decimal("102.00")
    assert (Decimal("100.03") - long_stop) / Decimal("100.03") * 100 <= 2
    assert (short_stop - Decimal("100.03")) / Decimal("100.03") * 100 <= 2


@pytest.mark.parametrize(
    "entry,tick,side,pct",
    [
        ("0", "0.05", "LONG", "2"),
        ("100", "0", "LONG", "2"),
        ("100", "0.05", "SIDEWAYS", "2"),
        ("100", "0.05", "LONG", "100"),
    ],
)
def test_invalid_stop_inputs_fail_closed(entry, tick, side, pct):
    with pytest.raises(ValueError):
        fixed_percentage_stop(entry, tick, side, pct)
