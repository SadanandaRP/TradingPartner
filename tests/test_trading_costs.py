from decimal import Decimal
import pytest
from services.trading_costs import calculate_equity_intraday_charges


def test_fyers_nse_intraday_charge_breakdown_contains_all_standard_levies():
    charges = calculate_equity_intraday_charges(
        entry_price="100", exit_price="102", quantity=10, side="LONG"
    )
    for field in ("brokerage", "exchange_transaction_charges", "stt",
                  "gst", "sebi_turnover_fee", "stamp_duty", "nse_ipft",
                  "total_charges"):
        assert Decimal(charges[field]) >= 0
    assert Decimal(charges["brokerage"]) == Decimal("0.61")
    assert Decimal(charges["stt"]) == Decimal("0.26")
    assert Decimal(charges["stamp_duty"]) == Decimal("0.03")
    assert charges["rate_card"] == "FYERS_NSE_EQUITY_INTRADAY_PUBLISHED_RATES"


def test_nse_cash_equity_ipft_uses_ten_rupees_per_crore_and_is_gst_taxable():
    # ₹100 buy + ₹100 sell at 50,000 shares = ₹1 crore total turnover.
    charges = calculate_equity_intraday_charges(
        entry_price="100", exit_price="100", quantity=50000, side="LONG"
    )
    assert Decimal(charges["nse_ipft"]) == Decimal("10.00")
    # GST includes brokerage, exchange, SEBI and IPFT charges.
    assert Decimal(charges["gst"]) == Decimal("66.06")
    assert Decimal(charges["total_charges"]) == Decimal("1833.05")


def test_intraday_short_trade_applies_stt_to_buyback_sell_leg():
    long = calculate_equity_intraday_charges(
        entry_price="100", exit_price="102", quantity=10, side="LONG"
    )
    short = calculate_equity_intraday_charges(
        entry_price="102", exit_price="100", quantity=10, side="SHORT"
    )
    assert long["stt"] == short["stt"]
    assert long["stamp_duty"] == short["stamp_duty"]


def test_intraday_brokerage_is_capped_per_executed_order():
    charges = calculate_equity_intraday_charges(
        entry_price="10000", exit_price="10100", quantity=100, side="LONG"
    )
    assert Decimal(charges["brokerage"]) == Decimal("40.00")


@pytest.mark.parametrize("kwargs", [
    {"entry_price": 0, "exit_price": 10, "quantity": 1},
    {"entry_price": 10, "exit_price": 11, "quantity": 0},
    {"entry_price": 10, "exit_price": 11, "quantity": 1.5},
    {"entry_price": 10, "exit_price": 11, "quantity": 1, "side": "BUY"},
])
def test_invalid_charge_inputs_are_rejected(kwargs):
    with pytest.raises(ValueError):
        calculate_equity_intraday_charges(**kwargs)
