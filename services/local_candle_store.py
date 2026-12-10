"""Deprecated compatibility shim for the retired persistent candle store.

Live and provider candles are process-local only. This module intentionally
performs no filesystem, SQLite, or environment-variable access. The function
names remain temporarily available for older integrations, but writes are
ignored and reads return no restored candles.
"""

def save_completed_candles(symbol: str, rows) -> int:
    """Compatibility no-op: candle persistence is disabled."""
    return 0


def load_session_candles(*, now_epoch: float | None = None) -> dict:
    """Compatibility no-op: a new process must build candles from fresh data."""
    return {}
