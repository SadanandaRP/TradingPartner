"""Verified NSE trading calendar and per-session intraday schedules.

Unknown special sessions are deliberately treated as non-trading until their
exchange timings are explicitly recorded in the calendar file.
"""
import hashlib
import http.cookiejar
import json
import os
import urllib.parse
import urllib.request
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
REGULAR_OPEN = time(9, 15)
REGULAR_CLOSE = time(15, 30)
BAR_MINUTES = 5


def _parse_special_sessions(raw):
    if not isinstance(raw, list):
        raise ValueError("invalid special_sessions schema")
    parsed = {}
    for item in raw:
        if not isinstance(item, dict):
            raise ValueError("invalid special session entry")
        day = date.fromisoformat(str(item["date"]))
        key = day.isoformat()
        if key in parsed:
            raise ValueError("duplicate special session date")
        status = str(item.get("status") or "BLOCKED").upper()
        entry = {
            "date": key,
            "session": str(item.get("session") or "SPECIAL").upper(),
            "status": status,
            "policy": str(item.get("policy") or ""),
            "event": str(item.get("event") or ""),
            "source": str(item.get("source") or ""),
        }
        if status == "VERIFIED":
            opening = time.fromisoformat(str(item["open_time"]))
            closing = time.fromisoformat(str(item["close_time"]))
            if opening.second or opening.microsecond or closing.second or closing.microsecond:
                raise ValueError("special session times must be minute-aligned")
            open_minutes = opening.hour * 60 + opening.minute
            close_minutes = closing.hour * 60 + closing.minute
            duration = close_minutes - open_minutes
            if (duration <= 0 or duration % BAR_MINUTES
                    or open_minutes % BAR_MINUTES or close_minutes % BAR_MINUTES):
                raise ValueError("special session boundaries and duration must align to five-minute bars")
            entry.update({
                "open_time": opening.isoformat(timespec="minutes"),
                "close_time": closing.isoformat(timespec="minutes"),
                "interval_minutes": BAR_MINUTES,
                "expected_candles": duration // BAR_MINUTES,
            })
        parsed[key] = entry
    return parsed


def _calendar_cache_path():
    configured = os.getenv("NSE_HOLIDAYS_CACHE_FILE")
    if configured:
        return Path(configured)
    return Path.home() / ".tradingpartner" / "cache" / "nse_holidays.json"


def _read_calendar_json(path):
    if not path.is_file():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("exchange") != "NSE":
        raise ValueError("invalid NSE calendar document")
    return data


def _parse_calendar_date(value):
    raw = str(value).strip()
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return datetime.strptime(raw, "%d-%b-%Y").date()


def _fetch_nse_cm_holidays(year, timeout=20):
    """Fetch the official NSE Capital Market trading-holiday list for one year."""
    cookie_jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(
        urllib.request.HTTPCookieProcessor(cookie_jar)
    )
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Accept-Language": "en-IN,en;q=0.9",
        "Connection": "keep-alive",
    }
    landing = urllib.request.Request(
        "https://www.nseindia.com/", headers={
            **headers, "Accept": "text/html,application/xhtml+xml",
        },
    )
    with opener.open(landing, timeout=timeout) as response:
        response.read(2048)

    page_url = "https://www.nseindia.com/resources/exchange-communication-holidays"
    api_url = (
        "https://www.nseindia.com/api/holiday-master?"
        + urllib.parse.urlencode({"type": "trading", "year": int(year)})
    )
    request = urllib.request.Request(
        api_url, headers={
            **headers,
            "Referer": page_url,
            "X-Requested-With": "XMLHttpRequest",
        },
    )
    with opener.open(request, timeout=timeout) as response:
        payload_bytes = response.read()
    payload = json.loads(payload_bytes.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("NSE holiday API returned an invalid payload")
    records = payload.get("CM")
    if not isinstance(records, list):
        raise ValueError("NSE holiday API did not return the CM segment")
    dates = set()
    for record in records:
        if not isinstance(record, dict) or not record.get("tradingDate"):
            raise ValueError("NSE CM holiday record has an invalid schema")
        holiday = _parse_calendar_date(record["tradingDate"])
        if holiday.year == int(year):
            dates.add(holiday.isoformat())
    if len(dates) < 5:
        raise ValueError(
            f"NSE CM holiday response for {year} is incomplete: {len(dates)} dates"
        )
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return {
        "holidays": sorted(dates),
        "source_url": api_url,
        "source_sha256": hashlib.sha256(canonical).hexdigest(),
        "retrieved_at": datetime.now(timezone.utc).isoformat(),
    }


def refresh_nse_holiday_calendar(years, *, force=False, timeout=20):
    """Refresh annual CM holidays from NSE; never replace a good snapshot on failure.

    The official holiday-master endpoint contains segment-specific holidays.
    Only the CM (cash-equity) segment is used by this historical replay.
    Special-session timings remain a separately verified schedule and are
    never inferred from the holiday endpoint.
    """
    requested_years = sorted({
        int(year) for year in (years or [])
        if not isinstance(year, bool) and str(year).isdigit()
    })
    cache_path = _calendar_cache_path()
    try:
        cache = _read_calendar_json(cache_path) or {
            "exchange": "NSE", "segment": "CM", "years": {},
            "history": {}, "special_sessions": [],
        }
        if (
            cache.get("segment", "CM") != "CM"
            or not isinstance(cache.get("years"), dict)
            or not isinstance(cache.get("history", {}), dict)
        ):
            raise ValueError("invalid NSE calendar cache schema")
    except Exception as exc:
        return {
            "updated_years": [], "skipped_years": [],
            "errors": {str(year): f"INVALID_CACHE: {str(exc)[:180]}" for year in requested_years},
            "cache_path": str(cache_path),
        }

    updated, skipped, errors = [], [], {}
    now = datetime.now(timezone.utc)
    for year in requested_years:
        existing = cache["years"].get(str(year))
        if isinstance(existing, dict) and not force:
            try:
                checked = datetime.fromisoformat(str(existing["retrieved_at"]))
                if checked.tzinfo is None:
                    checked = checked.replace(tzinfo=timezone.utc)
                existing_dates = {
                    _parse_calendar_date(value) for value in existing["holidays"]
                }
                source_hash = str(existing.get("source_sha256") or "").lower()
                valid_snapshot = (
                    len(existing_dates) >= 5
                    and all(value.year == year for value in existing_dates)
                    and str(existing.get("source_url") or "").startswith(
                        "https://www.nseindia.com/api/holiday-master?"
                    )
                    and len(source_hash) == 64
                    and all(char in "0123456789abcdef" for char in source_hash)
                )
                if valid_snapshot and 0 <= (now - checked).total_seconds() < 86400:
                    skipped.append(year)
                    continue
            except (KeyError, TypeError, ValueError):
                pass
        try:
            snapshot = _fetch_nse_cm_holidays(year, timeout=timeout)
            previous = cache["years"].get(str(year))
            if (
                isinstance(previous, dict)
                and previous.get("source_sha256") != snapshot.get("source_sha256")
            ):
                versions = cache.setdefault("history", {}).setdefault(str(year), [])
                if not any(
                    isinstance(item, dict)
                    and item.get("source_sha256") == previous.get("source_sha256")
                    for item in versions
                ):
                    versions.append(previous)
            cache["years"][str(year)] = snapshot
            updated.append(year)
        except Exception as exc:
            errors[str(year)] = f"{type(exc).__name__}: {str(exc)[:200]}"

    if updated:
        cache["updated_at"] = now.isoformat()
        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            temporary = cache_path.with_suffix(cache_path.suffix + ".tmp")
            temporary.write_text(
                json.dumps(cache, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            temporary.replace(cache_path)
        except Exception as exc:
            for year in updated:
                errors[str(year)] = (
                    f"CACHE_WRITE_FAILED: {type(exc).__name__}: {str(exc)[:160]}"
                )
            updated = []
    return {
        "updated_years": updated, "skipped_years": skipped,
        "errors": errors, "cache_path": str(cache_path),
    }


def load_nse_holidays(*, require_current_year=True):
    """Load the bundled verified calendar plus locally cached official NSE updates.

    The default preserves the current-year guard for existing consumers.
    Historical replay uses ensure_nse_calendar_years() for exact range-based
    coverage instead of requiring the machine's current year in every snapshot.
    """
    source_path = Path(os.getenv("NSE_HOLIDAYS_FILE", "data/nse_holidays.json"))
    cache_path = _calendar_cache_path()
    try:
        base = _read_calendar_json(source_path) or {
            "exchange": "NSE", "holidays": [], "special_sessions": [],
        }
        if not isinstance(base.get("holidays"), list):
            raise ValueError("invalid exchange calendar holidays schema")
        holidays = {_parse_calendar_date(value).isoformat() for value in base["holidays"]}
        special_sessions = _parse_special_sessions(base.get("special_sessions", []))
        declared_years = base.get("calendar_years")
        if declared_years is None:
            calendar_years = {_parse_calendar_date(value).year for value in holidays}
            calendar_years.update(date.fromisoformat(value).year for value in special_sessions)
        else:
            if (
                not isinstance(declared_years, list) or not declared_years
                or any(isinstance(value, bool) or not isinstance(value, int) for value in declared_years)
                or len(declared_years) != len(set(declared_years))
            ):
                raise ValueError("invalid calendar_years schema")
            calendar_years = set(declared_years)
        holiday_years = {_parse_calendar_date(value).year for value in holidays}
        holiday_years.update(date.fromisoformat(value).year for value in special_sessions)
        if not holiday_years.issubset(calendar_years):
            raise ValueError("calendar dates fall outside declared calendar_years")

        cache = _read_calendar_json(cache_path)
        cache_sources = {}
        if cache is not None:
            if cache.get("segment", "CM") != "CM" or not isinstance(cache.get("years"), dict):
                raise ValueError("invalid NSE calendar cache schema")
            for year_text, snapshot in cache["years"].items():
                year = int(year_text)
                if not isinstance(snapshot, dict) or not isinstance(snapshot.get("holidays"), list):
                    raise ValueError("invalid cached NSE calendar year")
                dates = {_parse_calendar_date(value).isoformat() for value in snapshot["holidays"]}
                source_url = str(snapshot.get("source_url") or "")
                source_hash = str(snapshot.get("source_sha256") or "")
                retrieved_at = str(snapshot.get("retrieved_at") or "")
                if len(dates) < 5:
                    raise ValueError("cached NSE holiday year is incomplete")
                if not source_url.startswith("https://www.nseindia.com/api/holiday-master?"):
                    raise ValueError("cached NSE holiday source is not the official CM endpoint")
                if len(source_hash) != 64 or any(char not in "0123456789abcdef" for char in source_hash.lower()):
                    raise ValueError("cached NSE holiday source hash is invalid")
                datetime.fromisoformat(retrieved_at)
                if any(date.fromisoformat(value).year != year for value in dates):
                    raise ValueError("cached NSE holiday date outside its declared year")
                holidays = {
                    value for value in holidays
                    if date.fromisoformat(value).year != year
                }
                holidays.update(dates)
                calendar_years.add(year)
                cache_sources[str(year)] = {
                    "source": "NSE_OFFICIAL_HOLIDAY_MASTER_CM",
                    "source_url": snapshot.get("source_url"),
                    "retrieved_at": snapshot.get("retrieved_at"),
                    "source_sha256": snapshot.get("source_sha256"),
                }
            calendar_history = cache.get("history", {})
            if not isinstance(calendar_history, dict):
                raise ValueError("invalid NSE calendar history schema")
            for year_text, versions in calendar_history.items():
                year = int(year_text)
                if not isinstance(versions, list):
                    raise ValueError("invalid NSE calendar history versions")
                for version in versions:
                    if not isinstance(version, dict) or not isinstance(version.get("holidays"), list):
                        raise ValueError("invalid historical NSE calendar snapshot")
                    version_dates = {
                        _parse_calendar_date(value) for value in version["holidays"]
                    }
                    version_hash = str(version.get("source_sha256") or "").lower()
                    if (
                        len(version_dates) < 5
                        or any(value.year != year for value in version_dates)
                        or not str(version.get("source_url") or "").startswith(
                            "https://www.nseindia.com/api/holiday-master?"
                        )
                        or len(version_hash) != 64
                        or any(char not in "0123456789abcdef" for char in version_hash)
                    ):
                        raise ValueError("historical NSE calendar snapshot failed validation")
                    datetime.fromisoformat(str(version.get("retrieved_at") or ""))

            cached_special = _parse_special_sessions(cache.get("special_sessions", []))
            special_sessions.update(cached_special)

        special_session_years = {
            date.fromisoformat(value).year for value in special_sessions
        }
        if not special_session_years.issubset(calendar_years):
            raise ValueError("special sessions fall outside declared calendar_years")

        seed_hash = (
            hashlib.sha256(source_path.read_bytes()).hexdigest()
            if source_path.is_file() else None
        )
        seed_sources = {
            str(year): {
                "source": "BUNDLED_VERIFIED_SEED",
                "source_path": str(source_path),
                "source_sha256": seed_hash,
            }
            for year in sorted(calendar_years)
            if seed_hash is not None
        }

        if not calendar_years:
            return {
                "available": False, "reason": "NSE_HOLIDAY_CALENDAR_EMPTY",
                "holidays": set(), "special_sessions": {}, "calendar_years": [],
                "path": str(source_path), "cache_path": str(cache_path),
            }
        if require_current_year and datetime.now(IST).date().year not in calendar_years:
            return {
                "available": False, "reason": "NSE_HOLIDAY_CALENDAR_STALE",
                "holidays": holidays, "special_sessions": special_sessions,
                "calendar_years": sorted(calendar_years),
                "path": str(source_path), "cache_path": str(cache_path),
            }
        return {
            "available": True, "reason": None, "holidays": holidays,
            "special_sessions": special_sessions,
            "calendar_years": sorted(calendar_years),
            "calendar_sources": {
                **seed_sources, **(base.get("calendar_sources") or {}), **cache_sources,
            },
            "path": str(source_path), "cache_path": str(cache_path),
        }
    except Exception as exc:
        return {
            "available": False, "reason": "NSE_HOLIDAY_FILE_INVALID",
            "detail": f"{type(exc).__name__}: {str(exc)[:240]}",
            "holidays": set(), "special_sessions": {},
            "calendar_years": [], "path": str(source_path),
            "cache_path": str(cache_path),
        }


def ensure_nse_calendar_years(
    required_years, *, refresh_missing=True, refresh_current_year=False
):
    """Return a calendar that covers the requested replay years.

    Missing historical/future years are fetched on demand. Callers may also
    request a daily refresh of the current year when it is in the replay range.
    """
    required = sorted({int(year) for year in (required_years or [])})
    calendar = load_nse_holidays(require_current_year=False)
    available_years = set(calendar.get("calendar_years") or [])
    missing = sorted(set(required) - available_years)
    refresh_years = set(missing)
    current_year = datetime.now(IST).date().year
    if refresh_current_year and current_year in required:
        refresh_years.add(current_year)
    refresh = {"updated_years": [], "skipped_years": [], "errors": {}}
    if refresh_years and refresh_missing:
        refresh = refresh_nse_holiday_calendar(refresh_years)
        calendar = load_nse_holidays(require_current_year=False)
        available_years = set(calendar.get("calendar_years") or [])
        missing = sorted(set(required) - available_years)
    calendar["required_calendar_years"] = required
    calendar["missing_calendar_years"] = missing
    calendar["refresh"] = refresh
    if missing:
        calendar["available"] = False
        calendar["reason"] = "NSE_HOLIDAY_CALENDAR_MISSING_REQUIRED_REPLAY_YEARS"
    return calendar


def nse_session_schedule(session_date: date, holidays=None, special_sessions=None):
    """Return verified 5m candle schedule, or None for a non-session/unknown special day."""
    if isinstance(session_date, datetime) or not isinstance(session_date, date):
        raise ValueError("session_date must be a date without a time component")
    holiday_dates = {str(value) for value in (holidays or [])}
    special_map = special_sessions or {}
    special = special_map.get(session_date.isoformat())
    if special is not None:
        if str(special.get("status") or "").upper() != "VERIFIED":
            return None
        opening = time.fromisoformat(special["open_time"])
        closing = time.fromisoformat(special["close_time"])
        return {
            "session_date": session_date.isoformat(),
            "open_time": opening,
            "close_time": closing,
            "interval_minutes": BAR_MINUTES,
            "expected_candles": int(special["expected_candles"]),
            "kind": str(special.get("session") or "SPECIAL"),
        }
    if session_date.weekday() >= 5 or session_date.isoformat() in holiday_dates:
        return None
    return {
        "session_date": session_date.isoformat(),
        "open_time": REGULAR_OPEN,
        "close_time": REGULAR_CLOSE,
        "interval_minutes": BAR_MINUTES,
        "expected_candles": 75,
        "kind": "REGULAR",
    }


def previous_nse_session(session_date: date, holidays: set[str], special_sessions=None) -> date:
    """Return the immediately preceding verified NSE session, including special sessions."""
    if isinstance(session_date, datetime) or not isinstance(session_date, date):
        raise ValueError("session_date must be a date without a time component")
    cursor = session_date - timedelta(days=1)
    while nse_session_schedule(cursor, holidays, special_sessions) is None:
        cursor -= timedelta(days=1)
    return cursor


def is_nse_trading_day(session_date: date, holidays: set[str] | None = None,
                       special_sessions=None) -> bool:
    return nse_session_schedule(session_date, holidays, special_sessions) is not None
