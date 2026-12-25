"""Fail-closed daily instrument-master and scanner policy primitives.

The caller must supply licensed historical candles and the official session calendar.
No synthetic candles are generated here.
"""
from __future__ import annotations
import csv
import io
import json
import os
from datetime import datetime, time
from pathlib import Path
import ssl
from decimal import Decimal
from urllib.parse import urlparse
from urllib.request import Request, build_opener, HTTPSHandler, HTTPRedirectHandler
from core.spec_controls import parse_canonical_decimal
from core.time_utils import IST

ALLOWED_MASTER_HOST = "public.fyers.in"
EXPECTED_MASTER_COLUMNS = {
    "symbol", "exch", "segment", "instrument_type", "tick_size",
    "min_lot_size", "isin", "company_name",
}

class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("cross-domain or redirected instrument-master URLs are rejected")

def fetch_instrument_master(url: str, *, timeout: float = 10.0) -> bytes:
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != ALLOWED_MASTER_HOST or parsed.port not in (None, 443):
        raise ValueError("instrument master must use HTTPS on public.fyers.in")
    if parsed.username or parsed.password:
        raise ValueError("credentials are not allowed in instrument-master URL")
    context = ssl.create_default_context()
    opener = build_opener(HTTPSHandler(context=context), _NoRedirect())
    request = Request(url, headers={"User-Agent": "TradingPartner-Research/1.0"})
    with opener.open(request, timeout=timeout) as response:
        if response.geturl() != url:
            raise ValueError("redirects are not allowed for instrument master")
        return response.read()

def validate_instrument_master(csv_bytes: bytes, *, session_date: str,
                               rolling_20_session_baseline: int,
                               required_columns: set[str] | None = None,
                               manual_review_override: bool = False) -> dict:
    required = required_columns or EXPECTED_MASTER_COLUMNS
    try:
        text = csv_bytes.decode("utf-8-sig")
        text = text.replace("\r\n","\n").replace("\r","\n")
        if "\n" not in text and r"\n" in text:
            text=text.replace(r"\n","\n")
        reader = csv.DictReader(io.StringIO(text))
        if reader.fieldnames:
            reader.fieldnames=[name.strip().lower() for name in reader.fieldnames]
        columns = set(reader.fieldnames or [])
        if not required.issubset(columns):
            return {"valid": False, "reason": "SCHEMA_MISMATCH", "missing_columns": sorted(required-columns)}
        rows = list(reader)
    except (UnicodeDecodeError, csv.Error):
        return {"valid": False, "reason": "CSV_PARSE_ERROR"}
    equities = []
    seen_symbols=set()
    for row in rows:
        if row.get("segment") != "NSE_CM":
            continue
        symbol = (row.get("symbol") or "").strip()
        if not symbol:
            return {"valid": False, "reason": "EMPTY_SYMBOL"}
        normalized=symbol.upper()
        if normalized in seen_symbols:
            return {"valid":False,"reason":"DUPLICATE_INSTRUMENT_SYMBOL","symbol":normalized}
        seen_symbols.add(normalized)
        try:
            tick = parse_canonical_decimal(row.get("tick_size", ""), field="tick_size")
        except ValueError:
            return {"valid": False, "reason": "INVALID_TICK_SIZE", "symbol": symbol}
        if tick <= 0:
            return {"valid": False, "reason": "INVALID_TICK_SIZE", "symbol": symbol}
        equities.append({"symbol": symbol, "tick_size": format(tick, "f"), "raw": row})
    count = len(equities)
    if rolling_20_session_baseline <= 0:
        return {"valid": False, "reason": "MISSING_ROLLING_BASELINE", "active_equity_count": count}
    deviation = abs(Decimal(count)-Decimal(rolling_20_session_baseline))/Decimal(rolling_20_session_baseline)
    anomalous = deviation > Decimal("0.15")
    if anomalous and not manual_review_override:
        return {"valid": False, "reason": "ACTIVE_COUNT_ANOMALY", "active_equity_count": count,
                "baseline": rolling_20_session_baseline, "deviation_pct": str(deviation*100)}
    return {"valid": True, "session_date": session_date, "active_equity_count": count,
            "baseline": rolling_20_session_baseline, "manual_review_override": bool(anomalous and manual_review_override),
            "instruments": equities}

def validate_trailing_20_sessions(*, sessions: list[str], bars_by_symbol: dict,
                                  timestamps_by_symbol: dict | None = None,
                                  expected_sessions: list[str] | None = None) -> dict:
    """Validate 72–75 real regular-session bars and expose exact rejection reasons."""
    observed = sorted(set(str(day) for day in sessions))
    selected = list(expected_sessions[-20:]) if expected_sessions is not None else observed[-20:]
    if len(selected) < 20 or len(set(selected)) != len(selected) or selected != sorted(selected):
        return {"valid": False, "reason": "INVALID_OR_INCOMPLETE_EXPECTED_SESSION_LIST",
                "sessions": selected, "expected_session_count": 20,
                "observed_session_count": len(observed)}
    try:
        if any(datetime.fromisoformat(day).date().isoformat() != day for day in selected):
            raise ValueError("invalid ISO session date")
    except (TypeError, ValueError):
        return {"valid": False, "reason": "INVALID_OR_INCOMPLETE_EXPECTED_SESSION_LIST",
                "sessions": selected, "expected_session_count": 20,
                "observed_session_count": len(observed)}

    def strict_whole_number(value, field, *, minimum=None):
        if isinstance(value, bool):
            raise ValueError(field + "_INVALID")
        try:
            number = Decimal(str(value))
        except Exception as exc:
            raise ValueError(field + "_INVALID") from exc
        if not number.is_finite() or number != number.to_integral_value():
            raise ValueError(field + "_INVALID")
        result = int(number)
        if minimum is not None and result < minimum:
            raise ValueError(field + "_INVALID")
        return result

    missing_sessions = [day for day in selected if day not in observed]
    rejected = {}
    timestamp_errors = {}
    session_bar_counts = {}
    regular_session_bar_counts = {}
    rejected_session_reasons = {}
    excluded_extended_session_timestamps = {}
    for symbol, per_session in bars_by_symbol.items():
        try:
            symbol_counts = {
                day: strict_whole_number(per_session.get(day, 0), "SESSION_BAR_COUNT", minimum=0)
                for day in selected
            }
        except ValueError as exc:
            rejected[symbol] = list(selected)
            rejected_session_reasons[symbol] = {
                day: str(exc) for day in selected
            }
            continue
        session_bar_counts[symbol] = symbol_counts
        missing = [day for day, count in symbol_counts.items() if count < 72]
        reasons = {day: "INSUFFICIENT_SESSION_BARS"
                   for day, count in symbol_counts.items() if count < 72}
        if timestamps_by_symbol is not None:
            symbol_times = timestamps_by_symbol.get(symbol, {})
            regular_counts = {}
            excluded_extended_by_day = {}
            for day in selected:
                raw = symbol_times.get(day, [])
                try:
                    stamps = [
                        strict_whole_number(x, "CANDLE_TIMESTAMP", minimum=1)
                        for x in raw
                    ]
                    if stamps != sorted(stamps) or len(stamps) != len(set(stamps)):
                        raise ValueError("OUT_OF_ORDER_OR_DUPLICATE_BAR")
                    regular = []
                    excluded_extended = []
                    for stamp in stamps:
                        local = datetime.fromtimestamp(stamp, IST)
                        if local.date().isoformat() != day:
                            raise ValueError("BAR_SESSION_DATE_MISMATCH")
                        clock = local.time().replace(tzinfo=None)
                        if clock.second or clock.microsecond or clock.minute % 5:
                            raise ValueError("BAR_NOT_ALIGNED_TO_5M_SESSION")
                        if time(9, 15) <= clock <= time(15, 25):
                            regular.append(stamp)
                        elif clock in (time(15, 30), time(15, 35)):
                            excluded_extended.append(stamp)
                        elif clock > time(15, 25) and len(excluded_extended) >= 2:
                            raise ValueError("TOO_MANY_EXTENDED_SESSION_BARS")
                        else:
                            raise ValueError("BAR_OUTSIDE_REGULAR_SESSION_NOT_RECOGNIZED_AS_EXTENDED")
                    raw_count = strict_whole_number(
                        per_session.get(day, 0), "SESSION_BAR_COUNT", minimum=0
                    )
                    if len(stamps) != raw_count:
                        raise ValueError("RAW_BAR_COUNT_MISMATCH")
                    if len(regular) < 72 or len(regular) > 75:
                        raise ValueError("REGULAR_SESSION_BAR_COUNT_OUTSIDE_72_TO_75")
                    regular_counts[day] = len(regular)
                    excluded_extended_by_day[day] = excluded_extended
                except (TypeError, ValueError, OverflowError, OSError) as exc:
                    reason = str(exc) or "INVALID_TIMESTAMP"
                    timestamp_errors.setdefault(symbol, {})[day] = reason
                    reasons[day] = reason
            # Preserve the raw provider count for diagnosis; report the
            # validated regular-session count separately rather than replacing
            # a rejected day's observed count with zero.
            regular_session_bar_counts[symbol] = regular_counts | {
                day: 0 for day in selected if day not in regular_counts
            }
            excluded_extended_session_timestamps[symbol] = {
                day: stamps for day, stamps in excluded_extended_by_day.items() if stamps
            }
            missing = sorted(set(missing) | set(timestamp_errors.get(symbol, {})))
        if reasons:
            rejected_session_reasons[symbol] = reasons
        if missing:
            rejected[symbol] = missing
    valid = not missing_sessions and not rejected and not timestamp_errors
    return {"valid": valid, "sessions": selected,
        "expected_session_count": len(selected), "observed_session_count": len(observed),
        "missing_expected_sessions": missing_sessions,
        "rejected_symbols": rejected, "timestamp_errors": timestamp_errors,
        "session_bar_counts": session_bar_counts,
        "regular_session_bar_counts": regular_session_bar_counts,
        "excluded_extended_session_timestamps": excluded_extended_session_timestamps,
        "rejected_session_reasons": rejected_session_reasons,
        "minimum_bars_per_session": 72, "expected_bars_per_session": 75,
        "timestamp_validation_enabled": timestamps_by_symbol is not None,
        "synthetic_candles_allowed": False}

def screen_equity(row: dict, *, india_vix: str, slot_margin_cap: str,
                  opening_gap_pct: str, max_sector_count: int = 5) -> tuple[bool, list[str]]:
    """Legacy compatibility screen; only the configured cash-slot margin cap is a hard filter."""
    reasons = []
    margin = parse_canonical_decimal(row["live_margin_per_share"])
    # Legacy helper mirrors the active scanner: spread and opening gap are
    # diagnostics/cost inputs, not independent candidate rejection rules.
    if margin > parse_canonical_decimal(slot_margin_cap): reasons.append("SLOT_MARGIN_CAP")
    return not reasons, reasons

def composite_score(*, liquidity_score: str, adr_score: str) -> Decimal:
    liquidity = parse_canonical_decimal(liquidity_score)
    adr = parse_canonical_decimal(adr_score)
    if not (0 <= liquidity <= 100 and 0 <= adr <= 100):
        raise ValueError("component scores must be between 0 and 100")
    return Decimal(".60")*liquidity + Decimal(".40")*adr

def rank_candidates(rows: list[dict], *, sector_cap: int | None = None, limit: int | None = None) -> list[dict]:
    """Rank globally first, then apply deterministic per-sector caps."""
    # Keep ranking aligned with the configured equity universe rather than a
    # historical hard-coded stock count. Import lazily to avoid module cycles.
    from services.market_data import WATCHLIST
    universe_size = len(WATCHLIST)
    limit = universe_size if limit is None else limit
    if sector_cap is not None and not 1 <= sector_cap <= universe_size:
        raise ValueError(f"sector_cap must be 1..{universe_size}")
    if not 1 <= limit <= universe_size:
        raise ValueError(f"limit must be 1..{universe_size}")
    ranked=[]
    for row in rows:
        score=composite_score(liquidity_score=row["liquidity_score"],adr_score=row["adr_score"])
        ranked.append({**row,"composite_score":str(score)})
    ranked.sort(key=lambda x:(-Decimal(x["composite_score"]),-Decimal(x["tod_rvol"]),
                              str(x["symbol"])))
    selected=[];counts={}
    for row in ranked:
        sector=str(row.get("sector") or "UNCLASSIFIED")
        if sector_cap is not None and counts.get(sector,0)>=sector_cap:
            continue
        selected.append(row);counts[sector]=counts.get(sector,0)+1
        if len(selected)>=limit:break
    return selected


def _parse_fyers_json_master(raw: bytes, *, session_date: str) -> dict:
    """Validate the official FYERS NSE-CM JSON master and return active equity ticks."""
    try:
        payload = json.loads(raw.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("FYERS instrument master is not valid UTF-8 JSON.") from exc
    if not isinstance(payload, dict) or len(payload) < 500:
        raise ValueError("FYERS NSE-CM master is incomplete (fewer than 500 records).")
    active = {}
    active_rows = {}
    for key, row in payload.items():
        if not isinstance(row, dict):
            continue
        try:
            exchange = int(row.get("exchange", 0))
            segment = int(row.get("segment", 0))
            instrument_type = int(row.get("exInstType", -1))
            trade_status = int(row.get("tradeStatus", 0))
        except (TypeError, ValueError, OverflowError):
            continue
        if exchange != 10 or segment != 10 or instrument_type != 0 or trade_status != 1:
            continue
        ticker = str(row.get("symTicker") or key).strip().upper()
        if not ticker.startswith("NSE:"):
            continue
        try:
            tick = parse_canonical_decimal(str(row.get("tickSize") or ""))
        except ValueError:
            continue
        if tick <= 0:
            continue
        active[ticker] = format(tick, "f")
        active_rows[ticker] = row

    from services.market_data import WATCHLIST
    security_controls = {}
    for name, ticker in WATCHLIST.items():
        row = active_rows.get(ticker.upper())
        if row is None:
            continue
        surveillance = row.get("asmGsmVal") if "asmGsmVal" in row else None
        cas_value = row.get("isCasEligible")
        cas_eligible = (cas_value is True or str(cas_value).strip().lower() == "true")
        security_controls[name] = {
            "trade_status": int(row.get("tradeStatus", 0)),
            "series": str(row.get("exSeries") or "").strip().upper(),
            "surveillance_status": (
                None if surveillance is None else str(surveillance).strip()
            ),
            "upper_price": row.get("upperPrice"),
            "lower_price": row.get("lowerPrice"),
            "previous_close": row.get("previousClose"),
            "cas_eligible": cas_eligible,
            "master_session_date": session_date,
            "source": "FYERS_NSE_CM_DAILY_SYMBOL_MASTER",
        }
    # A missing/inactive configured symbol is a per-symbol availability issue,
    # not a reason to reject the entire instrument master or stop the scanner.
    if len(active) < 500:
        raise ValueError("FYERS master contains too few active NSE cash equities.")
    return {
        "tick_sizes": {name: active[ticker.upper()] for name, ticker in WATCHLIST.items()
                       if ticker.upper() in active},
        "security_controls": security_controls,
        "security_controls_missing": [
            name for name in WATCHLIST if name not in security_controls
        ],
        "missing_watchlist_symbols": [
            name for name, ticker in WATCHLIST.items() if ticker.upper() not in active
        ],
        "active_equity_count": len(active),
        "master_record_count": len(payload),
    }


def load_instrument_tick_sizes(*, allow_network: bool = True):
    """Refresh and validate FYERS' official daily NSE-CM JSON master.

    A manually maintained 20-session count environment variable is not needed:
    the downloaded master is checked for a minimum
    universe size, active-trading flags, and valid tick sizes. Configured symbols
    absent from the active master are exposed individually and skipped by the
    scanner; they do not invalidate the available symbols. A configured baseline
    remains an optional anomaly guard.
    """
    path = Path(os.getenv(
        "FYERS_INSTRUMENT_MASTER_JSON_FILE",
        "data/fyers_nse_cm_sym_master.json",
    ))
    url = os.getenv(
        "FYERS_INSTRUMENT_MASTER_URL",
        "https://public.fyers.in/sym_details/NSE_CM_sym_master.json",
    ).strip()
    from datetime import timezone
    session_date = datetime.now(IST).date()
    try:
        needs_refresh = True
        if path.is_file():
            try:
                cached = _parse_fyers_json_master(path.read_bytes(), session_date=session_date.isoformat())
                cached_date = datetime.fromtimestamp(path.stat().st_mtime, IST).date()
                needs_refresh = cached_date != session_date
            except (OSError, ValueError, TypeError):
                needs_refresh = True

        if needs_refresh and not allow_network:
            return {
                "valid": False,
                "reason": "INSTRUMENT_MASTER_PRELOAD_NOT_READY",
                "detail": "A current-session validated local instrument master is not available; scanner network access is disabled.",
                "path": str(path),
                "source_url": url,
            }

        if needs_refresh:
            raw = fetch_instrument_master(url)
            parsed = _parse_fyers_json_master(raw, session_date=session_date.isoformat())
            path.parent.mkdir(parents=True, exist_ok=True)
            temp_path = path.with_suffix(path.suffix + ".tmp")
            temp_path.write_bytes(raw)
            temp_path.replace(path)
            cached = parsed

        baseline_raw = os.getenv("NSE_ACTIVE_EQUITY_BASELINE", "").strip()
        if baseline_raw:
            baseline = int(baseline_raw)
            if baseline <= 0:
                raise ValueError("NSE_ACTIVE_EQUITY_BASELINE must be a positive integer.")
            deviation = abs(cached["active_equity_count"] - baseline) / baseline
            if deviation > 0.15:
                return {
                    "valid": False,
                    "reason": "ACTIVE_COUNT_ANOMALY",
                    "active_equity_count": cached["active_equity_count"],
                    "baseline": baseline,
                    "deviation_pct": round(deviation * 100, 2),
                    "path": str(path),
                }

        return {
            "valid": True,
            "tick_sizes": cached["tick_sizes"],
            "security_controls": cached.get("security_controls") or {},
            "security_controls_missing": list(cached.get("security_controls_missing") or []),
            "missing_watchlist_symbols": list(cached.get("missing_watchlist_symbols") or []),
            "path": str(path),
            "active_equity_count": cached["active_equity_count"],
            "master_record_count": cached["master_record_count"],
            "session_date": session_date.isoformat(),
            "source": "FYERS_OFFICIAL_DAILY_NSE_CM_JSON",
            "baseline_source": "CONFIGURED_OPTIONAL" if baseline_raw else "STRUCTURAL_VALIDATION",
        }
    except (OSError, ValueError, TypeError, KeyError) as exc:
        return {
            "valid": False,
            "reason": "INSTRUMENT_MASTER_REFRESH_OR_VALIDATION_FAILED",
            "detail": str(exc),
            "path": str(path),
            "source_url": url,
        }
