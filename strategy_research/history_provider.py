"""Chunked, research-only FYERS history retrieval.

This adapter deliberately lives under strategy_research so the research
workflow can respect FYERS per-request date limits without changing the
shared market-data adapter used by live trading and startup preload.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal

from services.fyers_history import fetch_history, history_diagnostics
from services.market_data import MarketDataUnavailable


def fetch_research_history(
    symbol: str,
    resolution: str,
    days: int,
    *,
    end_date: date | None = None,
    use_cache: bool = True,
    budget_wait_seconds: float = 65,
) -> tuple[list[dict], dict]:
    """Fetch the existing 2x-calendar-day lookback in compliant date chunks.

    FYERS permits at most 100 calendar days for minute candles and 366 days
    for daily candles. fetch_history's public `days` argument expands to a
    2*days+1 calendar-day range, so each research chunk uses 49 days for
    intraday (99 calendar days) or 182 days for daily (365 calendar days).
    """
    if resolution not in {"1", "5", "15", "D"}:
        raise ValueError("resolution must be 1, 5, 15 or D")
    if not isinstance(days, int) or isinstance(days, bool) or not 1 <= days <= 365:
        raise ValueError("days must be an integer from 1 to 365")

    today = datetime.now().astimezone().date()
    end = end_date or today
    if isinstance(end, datetime) or not isinstance(end, date):
        raise ValueError("end_date must be a date, not a datetime")
    if end > today:
        raise ValueError("Historical end_date cannot be in the future")

    requested_start = end - timedelta(days=days * 2)
    chunk_days = 182 if resolution == "D" else 49
    chunk_calendar_days = chunk_days * 2
    cursor_end = end
    by_timestamp: dict[int, dict] = {}
    windows = []

    while cursor_end >= requested_start:
        chunk_start = max(
            requested_start,
            cursor_end - timedelta(days=chunk_calendar_days),
        )
        try:
            rows = fetch_history(
                symbol,
                resolution,
                chunk_days,
                end_date=cursor_end,
                use_cache=use_cache,
                budget_wait_seconds=budget_wait_seconds,
            )
            diag = history_diagnostics(
                symbol, resolution, chunk_days, end_date=cursor_end
            )
        except MarketDataUnavailable as exc:
            message = str(exc)
            # FYERS explicitly reports no_data for ranges before a symbol's
            # listing/availability date. That chunk contributes no rows; all
            # other provider errors (including invalid-input and rate limits)
            # remain visible and fail this symbol's history fetch.
            if "status='no_data'" in message.lower() or "no historical candles" in message.lower():
                rows = []
                diag = {"source": "FYERS_NO_DATA", "unique_candles": 0}
            else:
                raise

        accepted = 0
        for row in rows:
            stamp = int(row["timestamp"])
            candle_date = datetime.fromtimestamp(
                stamp, datetime.now().astimezone().tzinfo
            ).date()
            if candle_date < chunk_start or candle_date > cursor_end:
                continue
            previous = by_timestamp.get(stamp)
            if previous is not None:
                fields = ("open", "high", "low", "close", "volume")
                if tuple(Decimal(str(previous[k])) for k in fields) != tuple(
                    Decimal(str(row[k])) for k in fields
                ):
                    raise MarketDataUnavailable(
                        f"Conflicting research history candles for {symbol} "
                        f"resolution={resolution} timestamp={stamp}."
                    )
                continue
            by_timestamp[stamp] = dict(row)
            accepted += 1

        windows.append({
            "range_from": chunk_start.isoformat(),
            "range_to": cursor_end.isoformat(),
            "rows": accepted,
            "diagnostics": diag,
        })
        cursor_end = chunk_start - timedelta(days=1)

    candles = [by_timestamp[key] for key in sorted(by_timestamp)]
    diagnostics = {
        "source": "RESEARCH_CHUNKED_HISTORY",
        "request_limit_days": 366 if resolution == "D" else 100,
        "chunk_count": len(windows),
        "unique_candles": len(candles),
        "requested_range_from": requested_start.isoformat(),
        "requested_range_to": end.isoformat(),
        "windows": list(reversed(windows)),
    }
    if not candles:
        raise MarketDataUnavailable(
            f"No FYERS historical candles available for {symbol} "
            f"resolution={resolution} over {requested_start}..{end}."
        )
    return candles, diagnostics
