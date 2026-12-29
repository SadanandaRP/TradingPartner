"""Dated, historical-only FYERS MIS multiplier snapshot.

Only the user-supplied NSE snapshot dated 2026-12-29 is recorded here.
It is not backdated to earlier sessions. Add later snapshots as new dated records.
"""

HISTORICAL_MIS_SNAPSHOT_DATE = "2026-12-29"
HISTORICAL_MIS_SNAPSHOT_EXCHANGE = "NSE"
HISTORICAL_MIS_SNAPSHOT_SOURCE = "FYERS_USER_SUPPLIED_SNAPSHOT"
HISTORICAL_MIS_SNAPSHOT_SYMBOL_COUNT = 50

_FYERS_MIS_ROWS = (
    ("RELIANCE", "NSE", 5), ("HDFCBANK", "NSE", 5), ("BHARTIARTL", "NSE", 5),
    ("ICICIBANK", "NSE", 5), ("SBIN", "NSE", 5), ("TCS", "NSE", 5),
    ("BAJFINANCE", "NSE", 5), ("LT", "NSE", 5), ("HINDUNILVR", "NSE", 5),
    ("KOTAKBANK", "NSE", 5), ("INFY", "NSE", 5), ("SUNPHARMA", "NSE", 5),
    ("AXISBANK", "NSE", 5), ("ADANIPORTS", "NSE", 5), ("MARUTI", "NSE", 5),
    ("TITAN", "NSE", 5), ("M&M", "NSE", 5), ("HCLTECH", "NSE", 5),
    ("ETERNAL", "NSE", 5), ("ITC", "NSE", 5), ("ULTRACEMCO", "NSE", 5),
    ("ADANIENT", "NSE", 5), ("JSWSTEEL", "NSE", 5), ("BEL", "NSE", 5),
    ("NTPC", "NSE", 5), ("BAJAJFINSV", "NSE", 5), ("BAJAJ-AUTO", "NSE", 5),
    ("ONGC", "NSE", 5), ("NESTLEIND", "NSE", 5), ("ASIANPAINT", "NSE", 5),
    ("POWERGRID", "NSE", 5), ("COALINDIA", "NSE", 5), ("EICHERMOT", "NSE", 5),
    ("INDIGO", "NSE", 5), ("GRASIM", "NSE", 5), ("SHRIRAMFIN", "NSE", 5),
    ("HINDALCO", "NSE", 5), ("TATASTEEL", "NSE", 5), ("TECHM", "NSE", 5),
    ("SBILIFE", "NSE", 5), ("TRENT", "NSE", 5), ("BSE", "NSE", 5),
    ("JIOFIN", "NSE", 5), ("APOLLOHOSP", "NSE", 5), ("HDFCLIFE", "NSE", 5),
    ("CIPLA", "NSE", 5), ("DRREDDY", "NSE", 5), ("TATACONSUM", "NSE", 5),
    ("MAXHEALTH", "NSE", 5), ("TMPV", "NSE", 5),
)

def _validated_snapshot():
    """Build a duplicate-checked, NSE-only mapping from the supplied snapshot."""
    if len(_FYERS_MIS_ROWS) != HISTORICAL_MIS_SNAPSHOT_SYMBOL_COUNT:
        raise RuntimeError("HISTORICAL_MIS_SNAPSHOT_SYMBOL_COUNT_MISMATCH")
    result = {}
    for symbol, exchange, multiplier in _FYERS_MIS_ROWS:
        if exchange != HISTORICAL_MIS_SNAPSHOT_EXCHANGE:
            raise RuntimeError("HISTORICAL_MIS_SNAPSHOT_EXCHANGE_MISMATCH")
        if symbol in result:
            raise RuntimeError("DUPLICATE_HISTORICAL_MIS_SNAPSHOT_SYMBOL")
        if isinstance(multiplier, bool) or not isinstance(multiplier, int) or not 1 <= multiplier <= 5:
            raise RuntimeError("INVALID_HISTORICAL_MIS_SNAPSHOT_MULTIPLIER")
        result[symbol] = str(multiplier)
    if len(result) != HISTORICAL_MIS_SNAPSHOT_SYMBOL_COUNT:
        raise RuntimeError("HISTORICAL_MIS_SNAPSHOT_COVERAGE_MISMATCH")
    return result


def historical_mis_multipliers_by_session():
    """Return a fresh mapping; this snapshot applies only to its supplied date."""
    return {HISTORICAL_MIS_SNAPSHOT_DATE: dict(_validated_snapshot())}
