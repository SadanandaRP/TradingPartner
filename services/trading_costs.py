"""Itemised FYERS/NSE equity-intraday charge estimates.

Brokerage follows FYERS' equity-intraday pricing. Statutory levies follow the
applicable exchange and FYERS schedules, including NSE's revised cash-equity
IPFT contribution of Rs 10 per crore effective 2023-04-01. This calculator
models one executed buy and one executed sell; it excludes exceptional
call-and-trade/admin-square-off fees and delivery DP charges. Contract-note
reconciliation remains authoritative.
"""
from decimal import Decimal, ROUND_HALF_UP

CENT = Decimal("0.01")
BROKERAGE_CAP = Decimal("20")
BROKERAGE_RATE = Decimal("0.0003")       # 0.03% per executed order
NSE_EQUITY_RATE = Decimal("0.000030699") # 0.0030699% of turnover
STT_SELL_RATE = Decimal("0.00025")       # 0.025% sell side, intraday
STAMP_BUY_RATE = Decimal("0.00003")      # 0.003% buy side, intraday
SEBI_RATE = Decimal("0.000001")          # Rs 10 per crore
IPFT_RATE = Decimal("0.000001")         # Rs 10 per crore, NSE cash-equity rate effective 2023-04-01
GST_RATE = Decimal("0.18")


def _money(value):
    return Decimal(value).quantize(CENT, rounding=ROUND_HALF_UP)


def round_trip_cost_per_share(*, entry_price, exit_price, quantity, side="LONG"):
    """Return the paise-rounded, itemised round-trip charges per share.

    This is the common cost basis for realised R, excursion R and protective
    stop placement. It uses the same NSE cash-intraday rate card as the ledger.
    """
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity < 1:
        raise ValueError("Quantity must be a positive integer")
    charges = calculate_equity_intraday_charges(
        entry_price=entry_price, exit_price=exit_price,
        quantity=quantity, side=side,
    )
    return Decimal(charges["total_charges"]) / Decimal(quantity)


def calculate_equity_intraday_charges(*, entry_price, exit_price, quantity, side="LONG"):
    """Return paise-rounded itemised charges for one NSE equity intraday round trip."""
    entry = Decimal(str(entry_price))
    exit_ = Decimal(str(exit_price))
    if not entry.is_finite() or not exit_.is_finite() or entry <= 0 or exit_ <= 0:
        raise ValueError("Entry and exit prices must be finite and positive")
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity < 1:
        raise ValueError("Quantity must be a positive integer")
    side = str(side).upper()
    if side not in {"LONG", "SHORT"}:
        raise ValueError("side must be LONG or SHORT")

    entry_turnover = entry * quantity
    exit_turnover = exit_ * quantity
    buy_turnover, sell_turnover = (
        (entry_turnover, exit_turnover) if side == "LONG"
        else (exit_turnover, entry_turnover)
    )
    turnover = buy_turnover + sell_turnover
    brokerage_entry = min(BROKERAGE_CAP, entry_turnover * BROKERAGE_RATE)
    brokerage_exit = min(BROKERAGE_CAP, exit_turnover * BROKERAGE_RATE)
    brokerage = brokerage_entry + brokerage_exit
    exchange = turnover * NSE_EQUITY_RATE
    sebi = turnover * SEBI_RATE
    ipft = turnover * IPFT_RATE
    stt = sell_turnover * STT_SELL_RATE
    stamp_duty = buy_turnover * STAMP_BUY_RATE
    clearing = Decimal("0")  # FYERS published NSE cash-equity clearing charge
    gst = (brokerage + exchange + clearing + sebi + ipft) * GST_RATE
    raw = {
        "brokerage": brokerage,
        "exchange_transaction_charges": exchange,
        "clearing_charges": clearing,
        "sebi_turnover_fee": sebi,
        "nse_ipft": ipft,
        "stt": stt,
        "stamp_duty": stamp_duty,
        "gst": gst,
    }
    rounded = {name: _money(value) for name, value in raw.items()}
    rounded["total_charges"] = _money(sum(rounded.values(), Decimal("0")))
    rounded["buy_turnover"] = _money(buy_turnover)
    rounded["sell_turnover"] = _money(sell_turnover)
    rounded["total_turnover"] = _money(turnover)
    rounded["rate_card"] = "FYERS_NSE_EQUITY_INTRADAY_PUBLISHED_RATES"
    return {key: str(value) if isinstance(value, Decimal) else value
            for key, value in rounded.items()}
