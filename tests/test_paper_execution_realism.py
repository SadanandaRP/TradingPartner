"""Depth-based paper-fill realism: partial fills and missing liquidity."""
from decimal import Decimal

from execution.execution_quality import Level, walk_book


def test_buy_fill_consumes_only_observed_ask_depth_and_reports_partial_fill():
    result = walk_book(
        "BUY",
        10,
        [
            Level(Decimal("100.00"), 4),
            Level(Decimal("100.10"), 3),
        ],
        "100.00",
    )

    assert result.filled_quantity == 7
    assert result.unfilled_quantity == 3
    assert result.status == "PARTIAL"
    assert result.average_price == Decimal("700.3") / Decimal("7")
    assert result.slippage_bps > 0


def test_missing_order_book_never_assumes_a_paper_fill():
    result = walk_book("BUY", 5, [], "100.00")

    assert result.filled_quantity == 0
    assert result.unfilled_quantity == 5
    assert result.average_price is None
    assert result.status == "NO_DEPTH_NO_FILL"
