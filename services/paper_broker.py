from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
from datetime import datetime,timezone,timedelta
import uuid
import json
from core.database import connect
from core.journal import append_event_in_transaction
from core.config import settings
from recovery.kill_switch import entries_blocked
from services.trading_costs import calculate_equity_intraday_charges
from services.trade_excursion_analytics import finalize_excursion_metrics
from services.paper_risk_config import (MAX_OPEN_POSITIONS, MAX_DAILY_LOSSES,
    DAILY_LOSS_LIMIT_PCT, WEEKLY_LOSS_LIMIT_PCT, MAX_PEAK_DRAWDOWN_PCT, GLOBAL_ACTIVE_STOP_RISK_PCT, RISK_PER_TRADE_PCT,
    CASH_UTILIZATION_CAP, MAX_PARTICIPATION_PCT, MIS_MAX_LEVERAGE,
    MINIMUM_STOP_DISTANCE_PCT, MAX_STOP_DISTANCE_PCT,
    PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER, get_starting_capital)

def positions():
    with connect() as db:return [dict(r) for r in db.execute("SELECT * FROM positions ORDER BY opened_at DESC")]

def _positive_decimal(value, name):
    try:
        result=Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"{name} must be a valid decimal price")
    if not result.is_finite() or result <= 0:
        raise ValueError(f"{name} must be finite and greater than zero")
    return result

def _validate_max_open_positions(value=None):
    """Return the central slot limit; reject caller-supplied overrides."""
    if value is not None and (
            not isinstance(value, int) or isinstance(value, bool)
            or value != MAX_OPEN_POSITIONS):
        raise ValueError("max_open_positions must match the configured paper position limit")
    return MAX_OPEN_POSITIONS

def _validate_quantity(value):
    """Validate share quantity shape; sizing and liquidity gates set its limit."""
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise ValueError("Quantity must be a positive integer")
    return value


def _validate_paper_stop_distance(entry, stop, atr14):
    """Enforce ATR/0.45% minimum and 1.50% maximum on manual paper entries."""
    entry_value = _positive_decimal(entry, "entry")
    stop_value = _positive_decimal(stop, "stop")
    atr_value = _positive_decimal(atr14, "atr14")
    distance = abs(entry_value - stop_value)
    minimum = max(atr_value, entry_value * MINIMUM_STOP_DISTANCE_PCT / Decimal("100"))
    maximum = entry_value * MAX_STOP_DISTANCE_PCT / Decimal("100")
    if minimum > maximum:
        raise ValueError("PAPER_STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM")
    if distance < minimum:
        raise ValueError("PAPER_STOP_DISTANCE_BELOW_ATR_OR_0_45_PERCENT_FLOOR")
    if distance > maximum:
        raise ValueError("PAPER_STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM")
    return {"distance": str(distance), "minimum": str(minimum), "maximum": str(maximum)}


def _validate_paper_participation(quantity, bar_volume):
    """Apply the same completed-5m participation ceiling to every paper entry path."""
    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity < 1:
        raise ValueError("Quantity must be a positive integer")
    try:
        volume = Decimal(str(bar_volume))
        cap_pct = Decimal(str(MAX_PARTICIPATION_PCT))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("PAPER_PARTICIPATION_EVIDENCE_INVALID") from exc
    if (not volume.is_finite() or volume <= 0
            or volume != volume.to_integral_value()
            or not cap_pct.is_finite() or not (0 < cap_pct <= 100)):
        raise ValueError("PAPER_PARTICIPATION_EVIDENCE_INVALID")
    maximum = volume * cap_pct / Decimal("100")
    if Decimal(quantity) > maximum:
        raise ValueError("PAPER_PARTICIPATION_CAP_EXCEEDED")
    return {"maximum_quantity": str(maximum), "observed_5m_volume": str(volume),
            "participation_cap_pct": str(cap_pct)}


def _fresh_open_position_unrealized_pnl(db, *, opened_since=None, quote_rows=None):
    """Mark open paper positions from fresh socket quotes; optionally restrict to this session."""
    sql = ("SELECT symbol,side,quantity,entry_price FROM positions WHERE status='OPEN' "
           "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
           "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'")
    params = ()
    if opened_since is not None:
        sql += " AND opened_at>=?"
        params = (opened_since,)
    rows = db.execute(sql, params).fetchall()
    if not rows:
        return Decimal("0")
    from services.market_data import canonical_symbol, validate_quote
    from services.quote_snapshot_store import read_quotes
    symbols = list(dict.fromkeys(canonical_symbol(row["symbol"]) for row in rows))
    quotes = quote_rows if quote_rows is not None else read_quotes(symbols, max_age_seconds=15)
    unrealized = Decimal("0")
    for position in rows:
        symbol = canonical_symbol(position["symbol"])
        quote = quotes.get(symbol)
        if not quote or quote.get("source") != "FYERS_DATA_SOCKET":
            raise ValueError("OPEN_POSITION_MARK_UNAVAILABLE:" + symbol)
        check = validate_quote(
            bid=quote.get("bid"), ask=quote.get("ask"), ltp=quote.get("ltp"),
            volume=quote.get("volume"), timestamp=quote.get("last_trade_timestamp"),
            received_at=quote.get("received_at"), max_age_seconds=15,
        )
        if not check.get("quote_valid"):
            raise ValueError("OPEN_POSITION_MARK_STALE_OR_INVALID:" + symbol)
        entry = _positive_decimal(position["entry_price"], "open_entry")
        mark = _positive_decimal(
            quote["bid"] if position["side"] == "LONG" else quote["ask"],
            "open_executable_mark",
        )
        raw_quantity = position["quantity"]
        if isinstance(raw_quantity, bool):
            raise ValueError("OPEN_POSITION_MARK_FIELDS_INVALID:" + symbol)
        try:
            quantity_decimal = Decimal(str(raw_quantity))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise ValueError("OPEN_POSITION_MARK_FIELDS_INVALID:" + symbol) from exc
        if (not quantity_decimal.is_finite() or quantity_decimal < 1
                or quantity_decimal != quantity_decimal.to_integral_value()):
            raise ValueError("OPEN_POSITION_MARK_FIELDS_INVALID:" + symbol)
        quantity = int(quantity_decimal)
        side = str(position["side"]).upper()
        if side not in {"LONG", "SHORT"}:
            raise ValueError("OPEN_POSITION_MARK_FIELDS_INVALID:" + symbol)
        gross = (mark - entry) * quantity * (1 if side == "LONG" else -1)
        charges = calculate_equity_intraday_charges(
            entry_price=entry, exit_price=mark, quantity=quantity, side=side,
        )
        unrealized += gross - Decimal(str(charges["total_charges"]))
    return unrealized


def open_position(symbol,side,qty,bid,ask,stop,target,*,strategy_managed=False,session_key=None,
                  tick_size=None,entry_metadata=None,quote_snapshot=None,
                  require_market_session=False,max_open_positions=None,
                  expected_trigger_bar_timestamp=None,expected_feed_generation=None):
    """Create a paper fill only after a final, serialized safety check.

    This is deliberately not a broker gateway: it never submits an exchange order.
    """
    if not settings.paper_only or settings.live_orders_enabled:
        raise RuntimeError("Paper broker refuses operation outside PAPER_ONLY mode")
    max_open_positions = _validate_max_open_positions(max_open_positions)
    if side not in {"LONG","SHORT"}:raise ValueError("Invalid side")
    qty = _validate_quantity(qty)
    symbol=str(symbol).strip().upper()
    if not symbol or len(symbol)>40:raise ValueError("Invalid symbol")
    bid_d=_positive_decimal(bid,"bid");ask_d=_positive_decimal(ask,"ask")
    if bid_d>ask_d:raise ValueError("Crossed quote: bid cannot exceed ask")
    entry=ask_d if side=="LONG" else bid_d
    sl=_positive_decimal(stop,"stop");tp=_positive_decimal(target,"target")
    tick=_positive_decimal(tick_size,"tick_size") if tick_size is not None else None
    if tick is None:
        raise ValueError("PAPER_ENTRY_REQUIRES_INSTRUMENT_TICK_SIZE")
    for name,price in (("bid",bid_d),("ask",ask_d),("entry",entry),("stop",sl),("target",tp)):
        if price % tick != 0:
            raise ValueError(f"{name} price is not aligned to instrument tick size")
    if strategy_managed:
        if not require_market_session or not isinstance(session_key, str) or not session_key.strip():
            raise ValueError("STRATEGY_MANAGED_ENTRY_REQUIRES_SESSION_AND_FINAL_MARKET_VALIDATION")
        if tick is None:
            raise ValueError("STRATEGY_MANAGED_ENTRY_REQUIRES_INSTRUMENT_TICK_SIZE")
        if not isinstance(quote_snapshot, dict):
            raise ValueError("STRATEGY_MANAGED_ENTRY_REQUIRES_QUOTE_SNAPSHOT")
        if not isinstance(entry_metadata, dict):
            raise ValueError("STRATEGY_MANAGED_ENTRY_REQUIRES_ENTRY_METADATA")
        if expected_trigger_bar_timestamp is None:
            raise ValueError("STRATEGY_MANAGED_ENTRY_REQUIRES_TRIGGER_CANDLE_TIMESTAMP")
        try:
            if isinstance(expected_feed_generation, bool) or isinstance(expected_trigger_bar_timestamp, bool):
                raise ValueError("boolean candle evidence")
            generation_decimal = Decimal(str(expected_feed_generation))
            timestamp_decimal = Decimal(str(expected_trigger_bar_timestamp))
            if (not generation_decimal.is_finite() or not timestamp_decimal.is_finite()
                    or generation_decimal != generation_decimal.to_integral_value()
                    or timestamp_decimal != timestamp_decimal.to_integral_value()):
                raise ValueError("non-integer candle evidence")
            expected_generation = int(generation_decimal)
            trigger_stamp = int(timestamp_decimal)
        except (InvalidOperation, TypeError, ValueError, OverflowError):
            raise ValueError("STRATEGY_MANAGED_ENTRY_REQUIRES_VALID_CANDLE_GENERATION")
        if expected_generation <= 0 or trigger_stamp <= 0:
            raise ValueError("STRATEGY_MANAGED_ENTRY_REQUIRES_VALID_CANDLE_GENERATION")
        key_parts = session_key.split(":")
        if len(key_parts) != 3 or key_parts[0] != "paper_entry":
            raise ValueError("STRATEGY_ENTRY_SESSION_KEY_FORMAT_INVALID")
        try:
            parsed_day = datetime.strptime(key_parts[1], "%Y-%m-%d").date()
        except ValueError:
            raise ValueError("STRATEGY_ENTRY_SESSION_KEY_DATE_INVALID")
        if parsed_day.isoformat() != key_parts[1]:
            raise ValueError("STRATEGY_ENTRY_SESSION_KEY_DATE_INVALID")
        from services.market_data import canonical_symbol
        if canonical_symbol(key_parts[2]) != canonical_symbol(symbol):
            raise ValueError("STRATEGY_ENTRY_SESSION_KEY_SYMBOL_MISMATCH")
        metadata_types = {
            "module_scores": dict, "indicators": dict, "risk_checks": dict,
            "cost_economics": dict, "portfolio_risk": dict, "execution_contract": dict,
            "market_context": dict, "signal_evidence": dict,
        }
        for field, expected_type in metadata_types.items():
            if not isinstance(entry_metadata.get(field), expected_type):
                raise ValueError("STRATEGY_ENTRY_METADATA_INVALID:" + field)
        try:
            score_value = Decimal(str(entry_metadata.get("score")))
            runway_source = entry_metadata.get("runway_r")
            if runway_source is None:
                runway_source = (entry_metadata.get("execution_contract") or {}).get("executable_available_runway_r")
            runway_value = Decimal(str(runway_source))
        except (InvalidOperation, TypeError, ValueError):
            raise ValueError("STRATEGY_ENTRY_METADATA_SCORE_OR_RUNWAY_INVALID")
        if not score_value.is_finite() or not Decimal("0") <= score_value <= Decimal("100"):
            raise ValueError("STRATEGY_ENTRY_METADATA_SCORE_INVALID")
        try:
            minimum_score=Decimal(str(entry_metadata["risk_checks"].get("minimum_score")))
        except (InvalidOperation,TypeError,ValueError):
            raise ValueError("STRATEGY_ENTRY_MINIMUM_SCORE_MISSING")
        market_context=entry_metadata["market_context"]
        market_regime=str(market_context.get("regime") or "").upper()
        allowed_regimes={"STRONG_BULLISH","WEAK_BULLISH","STRONG_BEARISH","WEAK_BEARISH"}
        hysteresis=market_context.get("hysteresis") or {}
        signal_gate=market_context.get("signal_gate") or {}
        try:
            confirmations=int(hysteresis.get("confirmations") or 0)
            required_confirmations=int(hysteresis.get("required") or 0)
        except (TypeError,ValueError,OverflowError):
            confirmations=required_confirmations=0
        if (market_regime not in allowed_regimes
                or market_context.get("entries_allowed") is not True
                or hysteresis.get("confirmed") is not True
                or confirmations<2 or required_confirmations!=2
                or signal_gate.get("allowed") is not True
                or str(signal_gate.get("regime") or "").upper()!=market_regime):
            raise ValueError("STRATEGY_ENTRY_MARKET_REGIME_OR_HYSTERESIS_NOT_AUTHORIZED")
        expected_minimum_score=Decimal("82") if market_regime in {"WEAK_BULLISH","WEAK_BEARISH"} else Decimal("75")
        try:
            signal_gate_minimum=Decimal(str(signal_gate.get("minimum_score")))
        except (InvalidOperation,TypeError,ValueError):
            raise ValueError("STRATEGY_ENTRY_MARKET_REGIME_MINIMUM_SCORE_MISSING")
        if signal_gate_minimum!=expected_minimum_score:
            raise ValueError("STRATEGY_ENTRY_MARKET_REGIME_MINIMUM_SCORE_MISMATCH")
        if (not minimum_score.is_finite() or minimum_score!=expected_minimum_score
                or score_value<minimum_score):
            raise ValueError("STRATEGY_ENTRY_SCORE_BELOW_REGIME_MINIMUM")
        if entry_metadata["risk_checks"].get("trigger_valid") is not True:
            raise ValueError("STRATEGY_ENTRY_TRIGGER_NOT_VALIDATED")
        if not runway_value.is_finite() or runway_value < Decimal("2"):
            raise ValueError("STRATEGY_ENTRY_METADATA_RUNWAY_BELOW_2R")
        contract = entry_metadata["execution_contract"]
        if contract.get("contract_version") != "1":
            raise ValueError("STRATEGY_ENTRY_EXECUTION_CONTRACT_VERSION_INVALID")
        if contract.get("quote_source") != quote_snapshot.get("source"):
            raise ValueError("STRATEGY_ENTRY_EXECUTION_CONTRACT_QUOTE_PROVENANCE_MISMATCH")
        expected_contract = {
            "side": side,
            "entry_price": entry,
            "stop_loss": sl,
            "target_price": tp,
            "tick_size": tick,
        }
        for field, expected_value in expected_contract.items():
            actual_value = contract.get(field)
            if field == "side":
                matches = actual_value == expected_value
            else:
                try:
                    parsed_value = Decimal(str(actual_value))
                    matches = parsed_value.is_finite() and parsed_value == expected_value
                except (InvalidOperation, TypeError, ValueError):
                    matches = False
            if not matches:
                raise ValueError("STRATEGY_ENTRY_EXECUTION_CONTRACT_MISMATCH:" + field)
        from services.execution_contract import build_executable_order_terms
        recomputed_contract = build_executable_order_terms(
            entry_metadata["signal_evidence"], quote_snapshot,
        )
        for field in ("side","entry_price","stop_loss","target_price","one_r",
                      "target_r","executable_available_runway",
                      "executable_available_runway_r","tick_size"):
            expected_value = recomputed_contract.get(field)
            actual_value = contract.get(field)
            if field == "side":
                matches = actual_value == expected_value
            else:
                try:
                    actual_decimal = Decimal(str(actual_value))
                    expected_decimal = Decimal(str(expected_value))
                    matches = actual_decimal.is_finite() and actual_decimal == expected_decimal
                except (InvalidOperation, TypeError, ValueError):
                    matches = False
            if not matches:
                raise ValueError("STRATEGY_ENTRY_EXECUTION_CONTRACT_RECOMPUTE_MISMATCH:" + field)
        if contract.get("quote_source") != recomputed_contract.get("quote_source"):
            raise ValueError("STRATEGY_ENTRY_EXECUTION_CONTRACT_RECOMPUTE_QUOTE_SOURCE_MISMATCH")
    if entry_metadata is not None and (not strategy_managed or not isinstance(entry_metadata,dict)):
        raise ValueError("entry_metadata is only accepted as a strategy-managed dictionary")
    security_decision = None
    security_master = None
    security_master_mtime_ns = None
    if require_market_session:
        if not isinstance(quote_snapshot,dict):
            raise ValueError("A fresh FYERS quote snapshot is required for a final paper-entry check")
        from services.market_data import canonical_symbol,validate_quote
        quote_source = quote_snapshot.get("source")
        quote_upstream = quote_snapshot.get("upstream_source")
        trusted_quote_source = (
            quote_source in {"FYERS", "FYERS_DATA_SOCKET"}
            or (
                quote_source == "FYERS_QUOTE_SNAPSHOT_STORE"
                and quote_upstream in {"FYERS_DATA_SOCKET", "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT"}
            )
        )
        if not trusted_quote_source:
            raise ValueError("FINAL_MARKET_DATA_SOURCE_MUST_BE_TRUSTED_FYERS")
        if quote_snapshot.get("fyers_symbol")!=canonical_symbol(symbol):
            raise ValueError("FINAL_FYERS_QUOTE_SYMBOL_MISMATCH")
        check=validate_quote(bid=quote_snapshot.get("bid"),ask=quote_snapshot.get("ask"),
            ltp=quote_snapshot.get("ltp"),volume=quote_snapshot.get("volume"),
            timestamp=quote_snapshot.get("timestamp"),
            received_at=quote_snapshot.get("response_received_at") or quote_snapshot.get("snapshot_received_at"),max_age_seconds=15)
        if not check["entry_eligible"]:
            raise ValueError("FINAL_PAPER_QUOTE_EXPIRED_OR_INVALID:"+",".join(check["entry_rejection_reasons"]))
        if strategy_managed:
            from services.quote_snapshot_store import read_depths
            from services.market_data import validate_entry_top_of_book_depth
            depth=read_depths([canonical_symbol(symbol)],max_age_seconds=15).get(canonical_symbol(symbol))
            depth_check=validate_entry_top_of_book_depth(
                quote_snapshot,depth,side=side,quantity=qty,max_age_seconds=15)
            if not depth_check.get("valid"):
                raise ValueError("FINAL_ENTRY_DEPTH_SIZE_NOT_VERIFIED:"+",".join(depth_check.get("reasons",[])))
        else:
            # Manual entries use the explicit REST quote/depth preflight, but
            # the broker must independently revalidate the detached L2 book
            # immediately before commit. Never treat preflight approval alone
            # as proof that the depth snapshot is still fresh or sufficient.
            from services.market_data import validate_rest_entry_depth
            depth_check=validate_rest_entry_depth(
                quote_snapshot,symbol=symbol,side=side,quantity=qty,max_age_seconds=15)
            if not depth_check.get("valid"):
                raise ValueError("FINAL_MANUAL_ENTRY_DEPTH_NOT_VERIFIED:"+",".join(depth_check.get("reasons",[])))
        if Decimal(str(quote_snapshot.get("bid")))!=bid_d or Decimal(str(quote_snapshot.get("ask")))!=ask_d:
            raise ValueError("FINAL_FYERS_QUOTE_CHANGED_BEFORE_PAPER_COMMIT")
        from services.market_session import market_session_status
        from services.clock_health import get_clock_health
        clock_report = get_clock_health()
        session=market_session_status(clock_report=clock_report)
        if clock_report.get("status") != "VALID":
            raise ValueError("FINAL_ENTRY_CLOCK_NOT_VERIFIED")
        if not (session.get("calendar_verified") and session.get("is_trading_day")
                and session.get("market_open")):
            raise ValueError("FINAL_NSE_MARKET_SESSION_NOT_OPEN")
        if not session.get("entry_window_allowed_by_clock"):
            raise ValueError("FINAL_NSE_ENTRY_WINDOW_CLOSED_OR_UNVERIFIED")
        if session_key:
            parts=session_key.split(":")
            if len(parts)>=3 and parts[0] in {"paper_entry","strategy_entry"} and parts[1]!=session["session_date"]:
                raise ValueError("PAPER_ENTRY_SESSION_KEY_DATE_MISMATCH")
        # Load the daily security master after quote/session diagnostics, but
        # still before the serialized write transaction. The final transaction
        # rechecks file identity and symbol controls before committing.
        from pathlib import Path
        from services.scanner import load_instrument_tick_sizes
        security_master = load_instrument_tick_sizes(allow_network=False)
        if not security_master.get("valid") or not security_master.get("path"):
            raise ValueError("SECURITY_CONTROL_MASTER_UNAVAILABLE_OR_STALE")
        try:
            security_master_mtime_ns = Path(security_master["path"]).stat().st_mtime_ns
        except OSError as exc:
            raise ValueError("SECURITY_CONTROL_MASTER_UNAVAILABLE_OR_STALE") from exc
    if side=="LONG" and not sl<entry<tp:raise ValueError("LONG requires stop < entry < target")
    if side=="SHORT" and not tp<entry<sl:raise ValueError("SHORT requires target < entry < stop")
    # Refresh the weekly mark-to-market gate before taking the final write lock.
    # This reads the independent Quote Snapshot Store and does not issue FYERS REST requests.
    from services.risk import daily_paper_stats
    weekly_snapshot=daily_paper_stats()
    if not weekly_snapshot.get("weekly_available") or not weekly_snapshot.get("journal_available"):
        raise ValueError("WEEKLY_RISK_STATE_UNAVAILABLE")
    if weekly_snapshot.get("weekly_halted"):
        raise ValueError("WEEKLY_LOSS_LIMIT_REACHED")
    final_clock_report = None
    if require_market_session:
        # Refresh NTP before acquiring SQLite's write lock; only the quick
        # exchange-window check is repeated inside the serialized transaction.
        from services.clock_health import get_clock_health
        final_clock_report = get_clock_health()
        if final_clock_report.get("status") != "VALID":
            raise ValueError("FINAL_ENTRY_CLOCK_NOT_VERIFIED")
    pid="PAPER-"+uuid.uuid4().hex[:10].upper();now=datetime.now(timezone.utc).isoformat()
    # BEGIN IMMEDIATE serializes competing writers so slot/duplicate checks cannot race.
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            if entries_blocked(db):
                raise ValueError("ENTRY_BLOCKED_BY_HIERARCHICAL_KILL_SWITCH")
            legacy=db.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
            if legacy and str(legacy["value"]).upper() not in {"OFF","0","FALSE",""}:
                raise ValueError("ENTRY_BLOCKED_BY_LEGACY_KILL_SWITCH")
            if require_market_session:
                # Revalidate the executable quote, canonical candle evidence and
                # exchange session inside the serialized position transaction.
                from services.market_data import canonical_symbol, validate_quote
                from services.quote_snapshot_store import read_quotes
                latest_rows = read_quotes([canonical_symbol(symbol)], max_age_seconds=15)
                latest_quote = latest_rows.get(canonical_symbol(symbol))
                if (not latest_quote or latest_quote.get("source") != "FYERS_DATA_SOCKET"
                        or latest_quote.get("fyers_symbol") != canonical_symbol(symbol)):
                    raise ValueError("FINAL_LATEST_QUOTE_SNAPSHOT_UNAVAILABLE_OR_UNTRUSTED")
                final_quote_check=validate_quote(
                    bid=latest_quote.get("bid"),ask=latest_quote.get("ask"),
                    ltp=latest_quote.get("ltp"),volume=latest_quote.get("volume"),
                    timestamp=latest_quote.get("last_trade_timestamp"),
                    received_at=latest_quote.get("received_at"),
                    max_age_seconds=15,
                )
                if not final_quote_check["entry_eligible"]:
                    raise ValueError("FINAL_PAPER_QUOTE_EXPIRED_OR_INVALID:"+",".join(final_quote_check["entry_rejection_reasons"]))
                # The final serialized check requires current socket top-of-book
                # size for both strategy and operator-authorized paper entries.
                from services.quote_snapshot_store import read_depths
                from services.market_data import validate_entry_top_of_book_depth
                final_depth=read_depths([canonical_symbol(symbol)],max_age_seconds=15).get(canonical_symbol(symbol))
                final_depth_check=validate_entry_top_of_book_depth(
                    latest_quote,final_depth,side=side,quantity=qty,max_age_seconds=15,
                )
                if not final_depth_check.get("valid"):
                    raise ValueError("FINAL_ENTRY_DEPTH_SIZE_NOT_VERIFIED:"+",".join(final_depth_check.get("reasons",[])))
                if (Decimal(str(latest_quote.get("bid"))) != bid_d
                        or Decimal(str(latest_quote.get("ask"))) != ask_d
                        or Decimal(str(latest_quote.get("ltp"))) != Decimal(str(quote_snapshot.get("ltp")))):
                    raise ValueError("FINAL_FYERS_EXECUTABLE_QUOTE_CHANGED_BEFORE_PAPER_COMMIT")
                final_session=market_session_status(clock_report=final_clock_report)
                if not (final_session.get("calendar_verified") and final_session.get("is_trading_day")
                        and final_session.get("market_open")):
                    raise ValueError("FINAL_NSE_MARKET_SESSION_NOT_OPEN")
                if not final_session.get("entry_window_allowed_by_clock"):
                    raise ValueError("FINAL_NSE_ENTRY_WINDOW_CLOSED_OR_UNVERIFIED")
                # Recheck daily exchange security controls from the local,
                # validated FYERS NSE-CM master inside the serialized commit.
                # This path is local-file only: it never consumes FYERS REST quota.
                from pathlib import Path
                from services.market_data import display_symbol
                from services.security_controls import evaluate_security_control
                try:
                    current_master_mtime_ns = Path(security_master["path"]).stat().st_mtime_ns
                except (OSError, TypeError, KeyError) as exc:
                    raise ValueError("FINAL_SECURITY_CONTROL_MASTER_UNAVAILABLE_OR_STALE") from exc
                symbol_key = display_symbol(symbol)
                if (not security_master.get("valid")
                        or current_master_mtime_ns != security_master_mtime_ns
                        or symbol_key not in (security_master.get("tick_sizes") or {})
                        or symbol_key not in (security_master.get("security_controls") or {})):
                    raise ValueError("FINAL_SECURITY_CONTROL_MASTER_UNAVAILABLE_OR_STALE")
                master_tick = Decimal(str(security_master["tick_sizes"][symbol_key]))
                if tick_size is None or master_tick != Decimal(str(tick_size)):
                    raise ValueError("FINAL_INSTRUMENT_TICK_SIZE_CHANGED")
                security_decision = evaluate_security_control(
                    security_master["security_controls"][symbol_key],
                    side=side, ltp=latest_quote.get("ltp"),
                )
                if not security_decision["allowed"]:
                    raise ValueError("FINAL_SECURITY_REGULATORY_CONTROL_BLOCKED:"
                                     + ",".join(security_decision["reasons"]))
                if strategy_managed:
                    from services.entry_authority import _validated_local_candle_evidence
                    evidence = _validated_local_candle_evidence(
                        symbol, expected_trigger_bar_timestamp,
                        expected_signal=entry_metadata.get("signal_evidence"),
                    )
                    if not evidence.get("valid"):
                        raise ValueError("FINAL_CANDLE_STORE_EVIDENCE_REJECTED:" + str(evidence.get("reason")))
                    if int(evidence.get("active_feed_generation") or 0) != int(expected_feed_generation):
                        raise ValueError("FINAL_CANDLE_STORE_FEED_GENERATION_CHANGED")
                    trigger_volume = evidence.get("trigger_bar_volume")
                else:
                    # Manual paper entries are not exempt from market-capacity
                    # controls. Use the latest completed 5m Candle Store bar;
                    # never substitute LTP volume or an unverified REST candle.
                    from services.portfolio_observations import current_5m_bar_observation
                    active_bar = current_5m_bar_observation(symbol)
                    trigger_volume = active_bar["volume"]
                    from services.rolling_indicators import get_indicator_snapshot
                    indicator = get_indicator_snapshot(symbol)
                    try:
                        indicator_feed = int(indicator.get("feed_generation"))
                        bar_feed = int(active_bar.get("feed_generation"))
                        indicator_bar = int(indicator.get("latest_5m_timestamp"))
                        completed_bar = int(active_bar.get("latest_completed_timestamp"))
                    except (AttributeError,TypeError,ValueError,OverflowError):
                        indicator_feed = bar_feed = indicator_bar = completed_bar = 0
                    if (not isinstance(indicator,dict) or indicator.get("status")!="READY"
                            or indicator.get("indicator_source")!="CANDLE_STORE_COMPLETED_CANDLES"
                            or indicator_feed<=0 or indicator_feed!=bar_feed
                            or indicator_bar<=0 or indicator_bar!=completed_bar):
                        raise ValueError("MANUAL_ENTRY_ROLLING_ATR_STALE_OR_MISALIGNED")
                    _validate_paper_stop_distance(entry, sl, indicator.get("atr14"))
                _validate_paper_participation(qty, trigger_volume)
            capital_row=db.execute(
                "SELECT value FROM app_state WHERE key='paper_account_starting_capital'"
            ).fetchone()
            starting_capital=Decimal(str(capital_row["value"])) if capital_row else get_starting_capital()
            if starting_capital is None or not starting_capital.is_finite() or starting_capital<=0:
                raise ValueError("PAPER_STARTING_CAPITAL_NOT_CONFIGURED")
            # Preserve Decimal precision for all monetary aggregation.
            realised_rows=db.execute(
                "SELECT net_pnl FROM positions WHERE status='CLOSED' "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'"
            ).fetchall()
            realised_total=sum((Decimal(str(row["net_pnl"] or "0")) for row in realised_rows),Decimal("0"))
            from zoneinfo import ZoneInfo
            ist=ZoneInfo("Asia/Kolkata")
            session_day=datetime.now(ist).date()
            day_start=datetime.combine(session_day,datetime.min.time(),tzinfo=ist).astimezone(timezone.utc).isoformat()
            day_end=datetime.combine(session_day+timedelta(days=1),datetime.min.time(),tzinfo=ist).astimezone(timezone.utc).isoformat()
            # Account equity and weekly risk include every open position. Daily
            # loss includes only positions opened in this NSE session, avoiding
            # charging carried overnight P&L to today's loss budget.
            # Both account equity and daily P&L use the same detached quote snapshot.
            from services.market_data import canonical_symbol
            from services.quote_snapshot_store import read_quotes
            open_mark_rows=db.execute(
                "SELECT symbol FROM positions WHERE status='OPEN' "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'"
            ).fetchall()
            mark_symbols=list(dict.fromkeys(canonical_symbol(row["symbol"]) for row in open_mark_rows))
            quote_rows=read_quotes(mark_symbols,max_age_seconds=15) if mark_symbols else {}
            account_unrealized=_fresh_open_position_unrealized_pnl(db,quote_rows=quote_rows)
            daily_unrealized=_fresh_open_position_unrealized_pnl(db,opened_since=day_start,quote_rows=quote_rows)
            account_equity=starting_capital+realised_total+account_unrealized
            if account_equity<=0:
                raise ValueError("PAPER_ACCOUNT_EQUITY_DEPLETED")
            # Independently refresh the persisted account high-water mark inside
            # the serialized broker transaction; the preflight snapshot alone
            # is not final authorization evidence.
            from services.risk import update_peak_equity_drawdown_state
            peak_drawdown=update_peak_equity_drawdown_state(
                db,current_equity=account_equity,starting_equity=starting_capital,
            )
            if peak_drawdown.get("threshold_active"):
                raise ValueError("PAPER_PEAK_DRAWDOWN_LIMIT_REACHED")
            carried=db.execute(
                "SELECT position_id FROM positions WHERE status='OPEN' AND opened_at<? "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%' LIMIT 1",
                (day_start,),
            ).fetchone()
            if carried:
                raise ValueError("CARRIED_POSITION_RECOVERY_REQUIRED")
            daily_rows=db.execute(
                "SELECT net_pnl FROM positions WHERE status='CLOSED' AND closed_at>=? AND closed_at<? "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'",
                (day_start,day_end),
            ).fetchall()
            daily_values=[Decimal(str(row["net_pnl"] or "0")) for row in daily_rows]
            daily_realized=sum(daily_values,Decimal("0"))
            daily_mtm_loss=max(Decimal("0"),-(daily_realized+daily_unrealized))
            # Daily loss is measured against start-of-day equity, not the
            # current equity inflated/deflated by today's realized and open P&L.
            day_start_equity=account_equity-daily_realized-daily_unrealized
            if not day_start_equity.is_finite() or day_start_equity<=0:
                raise ValueError("PAPER_DAY_START_EQUITY_UNAVAILABLE")
            daily_loss_cap=day_start_equity*DAILY_LOSS_LIMIT_PCT/Decimal("100")
            if daily_mtm_loss>=daily_loss_cap:
                raise ValueError("DAILY_LOSS_LIMIT_REACHED")
            from zoneinfo import ZoneInfo
            ist=ZoneInfo("Asia/Kolkata")
            session_day=datetime.now(ist).date()
            iso_week=session_day.isocalendar()
            week_key=f"{iso_week.year}-W{iso_week.week:02d}"
            weekly_state_row=db.execute(
                "SELECT value FROM app_state WHERE key='paper_weekly_risk_state'"
            ).fetchone()
            if not weekly_state_row:
                raise ValueError("WEEKLY_RISK_STATE_UNAVAILABLE")
            try:
                weekly_state=json.loads(weekly_state_row["value"])
                weekly_start_equity=Decimal(str(weekly_state["starting_equity"]))
                weekly_loss_pct=Decimal(str(weekly_state["loss_pct"]))
            except (TypeError,ValueError,KeyError,InvalidOperation):
                raise ValueError("WEEKLY_RISK_STATE_INVALID")
            if weekly_state.get("week_key")!=week_key or weekly_start_equity<=0:
                raise ValueError("WEEKLY_RISK_STATE_STALE")
            week_start=session_day-timedelta(days=session_day.weekday())
            week_start_utc=datetime.combine(week_start,datetime.min.time(),tzinfo=ist).astimezone(timezone.utc).isoformat()
            weekly_rows=db.execute(
                "SELECT net_pnl FROM positions WHERE status='CLOSED' AND closed_at>=? "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'",
                (week_start_utc,),
            ).fetchall()
            weekly_realized=sum((Decimal(str(row["net_pnl"] or "0")) for row in weekly_rows),Decimal("0"))
            weekly_net=weekly_realized+account_unrealized
            weekly_loss_pct=max(Decimal("0"),-weekly_net)/weekly_start_equity*Decimal("100")
            if weekly_state.get("halted") or weekly_loss_pct>=WEEKLY_LOSS_LIMIT_PCT:
                raise ValueError("WEEKLY_LOSS_LIMIT_REACHED")
            if sum(1 for value in daily_values if value<0)>=MAX_DAILY_LOSSES:
                raise ValueError("MAX_DAILY_LOSSES_REACHED")
            daily_loss=max(Decimal("0"),-daily_realized)
            if daily_loss>=daily_loss_cap:
                raise ValueError("DAILY_LOSS_LIMIT_REACHED")
            # Independent final transaction check: the strategy-level risk
            # assessment can be bypassed, so enforce the consecutive-loss halt
            # again while the account write lock is held.
            from services.risk import consecutive_paper_loss_count
            consecutive_losses=consecutive_paper_loss_count(db)
            from services.portfolio_risk_engine import consecutive_loss_multiplier
            streak_policy=consecutive_loss_multiplier(consecutive_losses,"0")
            if streak_policy["halt"]:
                raise ValueError("THREE_CONSECUTIVE_LOSSES")
            active_rows=db.execute(
                "SELECT position_id,symbol,entry_price,quantity,side,stop_loss,initial_stop_loss,entry_spread_pct,"
                "stop_slippage_multiplier,tick_size,mis_leverage_factor,opened_at,COALESCE(stop_loss,initial_stop_loss) AS risk_stop "
                "FROM positions WHERE status='OPEN' "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'"
            ).fetchall()
            # Every open paper position is managed by the guardian, regardless
            # of whether it originated from the scanner or the manual paper API.
            from services.paper_guardian_worker import entry_readiness
            guardian_gate=entry_readiness(active_positions=[dict(row) for row in active_rows])
            if not guardian_gate.get("ready"):
                raise ValueError("PAPER_GUARDIAN_NOT_READY:" + str(guardian_gate.get("reason") or "UNKNOWN"))
            committed_notional=sum((
                Decimal(str(row["entry_price"]))*Decimal(str(row["quantity"]))
                for row in active_rows
            ),Decimal("0"))
            candidate_notional=entry*Decimal(qty)
            # 4x is the maximum simulated MIS exposure. The 98% cap applies
            # to reserved margin, never to gross notional. Stop-risk, depth and
            # participation caps remain independent and can reduce quantity.
            committed_margin=Decimal("0")
            for active_position in active_rows:
                try:
                    raw_leverage=active_position["mis_leverage_factor"]
                    raw_leverage="1.00" if raw_leverage is None or str(raw_leverage).strip()=="" else raw_leverage
                    position_leverage=Decimal(str(raw_leverage))
                except (InvalidOperation,TypeError,ValueError):
                    raise ValueError("OPEN_POSITION_MIS_LEVERAGE_STATE_INVALID")
                if (not position_leverage.is_finite() or position_leverage<1
                        or position_leverage>MIS_MAX_LEVERAGE):
                    raise ValueError("OPEN_POSITION_MIS_LEVERAGE_STATE_INVALID")
                position_notional=Decimal(str(active_position["entry_price"]))*Decimal(str(active_position["quantity"]))
                committed_margin+=position_notional/position_leverage
            candidate_margin=candidate_notional/MIS_MAX_LEVERAGE
            if committed_margin+candidate_margin>account_equity*CASH_UTILIZATION_CAP:
                raise ValueError("PAPER_MIS_MARGIN_UTILIZATION_CAP_REACHED")
            # Recompute the final candidate stop risk with the same executable
            # spread and adverse stop-market slippage model used by sizing.
            # This is intentionally independent of the earlier policy snapshot:
            # the broker is the final serialized account-risk authority.
            from services.candidate_economics import round_trip_net_reward_risk
            midpoint=(ask_d+bid_d)/Decimal("2")
            observed_spread_pct=((ask_d-bid_d)/midpoint*Decimal("100")) if midpoint>0 else Decimal("0")
            candidate_stop_economics=round_trip_net_reward_risk(
                entry_price=entry,stop_price=sl,target_price=tp,quantity=qty,side=side,
                spread_pct=observed_spread_pct,entry_price_is_executable=True,
                tick_size=tick,
            )
            candidate_stop_risk=Decimal(str(candidate_stop_economics["net_risk_rupees"]))
            candidate_net_rr=Decimal(str(candidate_stop_economics["net_reward_risk"]))
            if not candidate_net_rr.is_finite() or candidate_net_rr<Decimal("2"):
                raise ValueError("MINIMUM_2R_NET_REWARD_AFTER_COSTS_NOT_MET")
            if candidate_stop_risk>account_equity*RISK_PER_TRADE_PCT/Decimal("100"):
                raise ValueError("PER_TRADE_RISK_LIMIT_REACHED")
            from services.risk import active_position_stop_risk
            active_risk_rows = [
                {
                    "status": "OPEN",
                    "entry_price": row["entry_price"],
                    "stop_loss": row["risk_stop"],
                    "initial_stop_loss": row["initial_stop_loss"] or row["risk_stop"],
                    "quantity": row["quantity"],
                    "side": row["side"],
                    "symbol": row["symbol"], "entry_spread_pct": row["entry_spread_pct"],
                    "stop_slippage_multiplier": row["stop_slippage_multiplier"],
                    "tick_size": row["tick_size"],
                }
                for row in active_rows
            ]
            active_stop_risk, active_risk_issues, legacy_spread_proxy_symbols = active_position_stop_risk(
                active_risk_rows, include_details=True, quote_rows=quote_rows,
            )
            if active_risk_issues:
                raise ValueError("ACTIVE_POSITION_STOP_RISK_UNAVAILABLE")
            if active_stop_risk+candidate_stop_risk>account_equity*GLOBAL_ACTIVE_STOP_RISK_PCT/Decimal("100"):
                raise ValueError("GLOBAL_ACTIVE_STOP_RISK_CAP_REACHED")
            if db.execute(
                "SELECT COUNT(*) n FROM positions WHERE status='OPEN' "
                "AND symbol NOT LIKE 'TEST-%' AND symbol NOT LIKE 'TEST_%' "
                "AND symbol NOT LIKE 'DEMO-%' AND symbol NOT LIKE 'DEMO_%'"
            ).fetchone()["n"]>=max_open_positions:
                limit_label={1:"one",2:"two",3:"three",4:"four"}[max_open_positions]
                raise ValueError(f"max {limit_label} open slots")
            if db.execute("SELECT 1 FROM positions WHERE status='OPEN' AND symbol=?",(symbol,)).fetchone():
                raise ValueError("SYMBOL_ALREADY_HAS_OPEN_POSITION")
            if session_key:
                if not isinstance(session_key,str) or not session_key.strip():
                    raise ValueError("Invalid strategy session reservation key")
                if db.execute("SELECT 1 FROM app_state WHERE key=?",(session_key,)).fetchone():
                    raise ValueError("ONE_ENTRY_PER_SYMBOL_PER_DAY")
            entry_liquidity_mode = "L2_TOP_OF_BOOK_SIZE_VERIFIED" if strategy_managed else (
                "L2_DEPTH_VERIFIED" if quote_snapshot and quote_snapshot.get("depth_source") in {"FYERS_DEPTH_SOCKET","FYERS_DEPTH"}
                else "L1_BEST_BID_ASK"
            )
            db.execute("""INSERT INTO positions(
                position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,
                opened_at,initial_stop_loss,peak_r,strategy_managed,tick_size,
                entry_spread_pct,stop_slippage_multiplier,entry_liquidity_mode,mis_leverage_factor
            ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",(
                pid,symbol,side,qty,str(entry),str(sl),str(tp),"OPEN",now,str(sl),"0",
                1 if strategy_managed else 0,str(tick) if tick is not None else None,
                str(observed_spread_pct),str(PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER),
                entry_liquidity_mode,str(MIS_MAX_LEVERAGE)
            ))
            if session_key:
                db.execute("INSERT INTO app_state(key,value) VALUES(?,?)",(session_key,pid))
            ev=append_event_in_transaction(db,"PAPER_ORDER_FILLED",{
                "position_id":pid,"symbol":symbol,"side":side,"qty":qty,"fill":str(entry),
                "strategy_managed":bool(strategy_managed),"session_key":session_key,
                "entry_spread_pct":str(observed_spread_pct),
                "stop_slippage_multiplier":str(PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER),
                "entry_liquidity_mode":entry_liquidity_mode,
                "mis_product_type":"INTRADAY","mis_max_leverage":str(MIS_MAX_LEVERAGE),
                "mis_leverage_factor":str(MIS_MAX_LEVERAGE),
                "simulated_margin_used":str(candidate_margin),
                "gross_position_notional":str(candidate_notional),
                "active_risk_legacy_spread_proxy_symbols":legacy_spread_proxy_symbols,
                "security_control":security_decision})
            strategy_ev=None
            if strategy_managed:
                metadata=entry_metadata or {}
                strategy_payload={"position_id":pid,"symbol":symbol,"side":side,
                    "quantity":qty,"source":"FYERS","mode":"PAPER"}
                for field in ("score","module_scores","indicators","risk_checks","runway_r",
                              "cost_economics","portfolio_risk","execution_contract","market_context","security_control"):
                    if field in metadata:strategy_payload[field]=metadata[field]
                strategy_ev=append_event_in_transaction(db,"STRATEGY_PAPER_ENTRY",strategy_payload)
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
    return {"position_id":pid,"symbol":symbol,"side":side,"quantity":qty,"entry_price":str(entry),
        "stop_loss":str(sl),"target_price":str(tp),"status":"OPEN",
        "strategy_managed":bool(strategy_managed),"entry_spread_pct":str(observed_spread_pct),
        "stop_slippage_multiplier":str(PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER),
        "entry_liquidity_mode":entry_liquidity_mode,"mis_leverage_factor":str(MIS_MAX_LEVERAGE),
        "security_control":security_decision,
        "simulated_margin_used":str(candidate_margin),"gross_position_notional":str(candidate_notional),
        "journal":ev,"strategy_journal":strategy_ev}

def _validate_exit_snapshot(position,bid_d,ask_d,quote_snapshot,*,allow_clock_unverified=False,allow_l1_fallback=False):
    from services.market_data import validate_executable_exit_quote
    l1_fallback = quote_snapshot.get("exit_liquidity_mode") == "L1_BEST_BID_ASK_PAPER_FALLBACK"
    if l1_fallback and not allow_l1_fallback:
        raise ValueError("L1_ONLY_EXIT_FALLBACK_RESERVED_FOR_AUTOMATIC_PROTECTIVE_EXITS")
    check=validate_executable_exit_quote(
        quote_snapshot, symbol=position["symbol"], side=position["side"],
        quantity=int(position["quantity"]), require_depth=not l1_fallback, max_age_seconds=15,
    )
    if (quote_snapshot.get("source") not in {"FYERS","FYERS_DATA_SOCKET"}
            or quote_snapshot.get("quote_source") != "FYERS_QUOTE_SNAPSHOT_STORE"
            or quote_snapshot.get("upstream_source") != "FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT"
            or not check["valid"]):
        raise ValueError("FINAL_EXIT_FYERS_EXECUTABLE_BOOK_INVALID:" + ",".join(check["reasons"]))
    if check["bid"]!=bid_d or check["ask"]!=ask_d:
        raise ValueError("FINAL_EXIT_QUOTE_CHANGED_BEFORE_COMMIT")
    exit_price=bid_d if position["side"]=="LONG" else ask_d
    if position["tick_size"] and exit_price%Decimal(position["tick_size"])!=0:
        raise ValueError("FINAL_EXIT_PRICE_NOT_TICK_ALIGNED")
    from services.market_session import market_session_status
    session=market_session_status()
    session_valid=bool(session.get("calendar_verified") and session.get("is_trading_day")
                        and session.get("market_open"))
    # A triggered protective stop is a risk-reducing paper close. Do not let a
    # failed NTP/clock-health diagnostic strand it when the exchange calendar,
    # open-session state and fresh executable FYERS depth are still verified.
    if not session_valid or (not allow_clock_unverified and not session.get("clock_verified")):
        raise ValueError("FINAL_EXIT_SESSION_OR_CLOCK_NOT_VERIFIED")
    return check

def close_position(pid,bid,ask,reason="MANUAL",*,quote_snapshot=None):
    bid_d=_positive_decimal(bid,"bid");ask_d=_positive_decimal(ask,"ask")
    if bid_d>ask_d:raise ValueError("Crossed quote: bid cannot exceed ask")
    if not isinstance(quote_snapshot,dict):
        raise ValueError("FINAL_EXIT_REQUIRES_VERIFIED_QUOTE_SNAPSHOT_STORE_OBSERVATION")
    with connect() as read_db:
        pre=read_db.execute("SELECT * FROM positions WHERE position_id=? AND status='OPEN'",(pid,)).fetchone()
    if not pre:raise ValueError("Open paper position not found or already closed")
    _validate_exit_snapshot(pre,bid_d,ask_d,quote_snapshot,allow_clock_unverified=(reason in {"AUTO_STOP","RECOVERY_PRIOR_SESSION"}),allow_l1_fallback=(reason in {"AUTO_STOP","EOD_SQUARE_OFF","RECOVERY_PRIOR_SESSION"}))
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            p=db.execute("SELECT * FROM positions WHERE position_id=? AND status='OPEN'",(pid,)).fetchone()
            if not p:raise ValueError("Open paper position not found or already closed")
            if pre is not None and (p["symbol"]!=pre["symbol"] or p["side"]!=pre["side"]
                    or int(p["quantity"])!=int(pre["quantity"]) or p["tick_size"]!=pre["tick_size"]):
                raise ValueError("POSITION_CHANGED_DURING_EXIT_VALIDATION")
            # Revalidate the exact detached L1/L2 observation after acquiring
            # SQLite's write lock, then require that both store observations are
            # still the latest ones before committing the paper fill.
            exit_check=_validate_exit_snapshot(
                p,bid_d,ask_d,quote_snapshot,
                allow_clock_unverified=(reason in {"AUTO_STOP","RECOVERY_PRIOR_SESSION"}),
                allow_l1_fallback=(reason in {"AUTO_STOP","EOD_SQUARE_OFF","RECOVERY_PRIOR_SESSION"}),
            )
            from services.quote_snapshot_store import read_quotes, read_depths
            from services.market_data import canonical_symbol
            canonical=canonical_symbol(p["symbol"])
            latest_quote=read_quotes([canonical],max_age_seconds=15).get(canonical)
            expected_quote_time=quote_snapshot.get("response_received_at")
            if (not latest_quote or latest_quote.get("source")!="FYERS_DATA_SOCKET"
                    or str(latest_quote.get("received_at"))!=str(expected_quote_time)
                    or (latest_quote.get("ltp") is not None
                        and str(latest_quote.get("ltp"))!=str(quote_snapshot.get("ltp")))):
                raise ValueError("FINAL_EXIT_QUOTE_SNAPSHOT_SUPERSEDED_BEFORE_COMMIT")
            if quote_snapshot.get("exit_liquidity_mode") == "L1_BEST_BID_ASK_PAPER_FALLBACK":
                if (str(latest_quote.get("bid")) != str(quote_snapshot.get("l1_bid"))
                        or str(latest_quote.get("ask")) != str(quote_snapshot.get("l1_ask"))
                        or str(quote_snapshot.get("bid")) != str(quote_snapshot.get("l1_bid"))
                        or str(quote_snapshot.get("ask")) != str(quote_snapshot.get("l1_ask"))):
                    raise ValueError("FINAL_L1_FALLBACK_PRICES_DO_NOT_MATCH_LATEST_SOCKET_QUOTE")
            if quote_snapshot.get("depth_source")=="FYERS_DEPTH_SOCKET":
                latest_depth=read_depths([canonical],max_age_seconds=15).get(canonical)
                if (not latest_depth
                        or str(latest_depth.get("received_at"))!=str(quote_snapshot.get("depth_snapshot_received_at"))):
                    raise ValueError("FINAL_EXIT_DEPTH_SNAPSHOT_SUPERSEDED_BEFORE_COMMIT")
            observed_exitp=Decimal(str(exit_check.get("executable_price") or (
                bid_d if p["side"]=="LONG" else ask_d
            )))
            exitp=observed_exitp
            modeled_exit_slippage=Decimal("0")
            if reason=="AUTO_STOP":
                midpoint=(bid_d+ask_d)/Decimal("2")
                if midpoint<=0:
                    raise ValueError("AUTO_STOP_SPREAD_MIDPOINT_INVALID")
                observed_spread_pct=(ask_d-bid_d)/midpoint*Decimal("100")
                multiplier=Decimal(str(p["stop_slippage_multiplier"] or PAPER_STOP_SLIPPAGE_SPREAD_MULTIPLIER))
                modeled_exit_slippage=Decimal(p["entry_price"])*observed_spread_pct/Decimal("100")*multiplier
                raw_fill=(observed_exitp-modeled_exit_slippage if p["side"]=="LONG"
                          else observed_exitp+modeled_exit_slippage)
                if p["tick_size"]:
                    tick=Decimal(p["tick_size"])
                    rounding=ROUND_FLOOR if p["side"]=="LONG" else ROUND_CEILING
                    exitp=(raw_fill/tick).to_integral_value(rounding=rounding)*tick
                else:
                    exitp=raw_fill
                if exitp<=0:
                    raise ValueError("AUTO_STOP_MODELED_FILL_NON_POSITIVE")
                modeled_exit_slippage=abs(observed_exitp-exitp)
            entry=Decimal(p["entry_price"]);qty=int(p["quantity"])
            gross=(exitp-entry)*qty if p["side"]=="LONG" else (entry-exitp)*qty
            charge_breakdown=calculate_equity_intraday_charges(entry_price=entry,exit_price=exitp,quantity=qty,side=p["side"])
            charge_breakdown.update({
                "observed_exit_quote_price":str(observed_exitp),
                "modeled_exit_price":str(exitp),
                "modeled_exit_slippage_per_share":str(modeled_exit_slippage),
                "exit_reason":reason,
                "exit_execution_model":"ADVERSE_STOP_SLIPPAGE_MODEL" if reason=="AUTO_STOP" else "EXECUTABLE_QUOTE",
            })
            costs=Decimal(charge_breakdown["total_charges"]);net=gross-costs
            closed_at=datetime.now(timezone.utc).isoformat()
            try:
                excursion_state=json.loads(p["excursion_json"] or "{}")
            except (TypeError,ValueError):
                excursion_state={}
            one_r=abs(entry-Decimal(p["initial_stop_loss"] or p["stop_loss"]))
            excursion=finalize_excursion_metrics(
                excursion_state,realised_net_pnl=net,one_r=one_r,quantity=qty
            )
            exit_liquidity_mode=quote_snapshot.get("exit_liquidity_mode") or (
                "L2_VERIFIED" if quote_snapshot.get("depth_source") in {"FYERS_DEPTH_SOCKET","FYERS_DEPTH"}
                else "L1_VERIFIED"
            )
            updated=db.execute("""UPDATE positions SET status='CLOSED',closed_at=?,exit_price=?,
              gross_pnl=?,net_pnl=?,costs_json=?,mfe_r=?,mae_r=?,realised_r=?,
              profit_given_back_r=?,excursion_json=?,observed_exit_price=?,
              modeled_exit_slippage_per_share=?,exit_liquidity_mode=?,exit_reason=?
              WHERE position_id=? AND status='OPEN'""",
              (closed_at,str(exitp),str(gross),str(net),json.dumps(charge_breakdown,sort_keys=True),
               excursion["mfe_r"],excursion["mae_r"],excursion["realised_r"],
               excursion["profit_given_back_r"],json.dumps(excursion_state,sort_keys=True),
               str(observed_exitp),
               str(modeled_exit_slippage) if reason=="AUTO_STOP" else None,
               exit_liquidity_mode,reason,pid))
            if updated.rowcount!=1:raise ValueError("Position close lost a concurrent state race")
            ev=append_event_in_transaction(db,"PAPER_POSITION_CLOSED",{
                "position_id":pid,"exit_price":str(exitp),"gross_pnl":str(gross),
                "estimated_costs":str(costs),"charge_breakdown":charge_breakdown,"net_pnl":str(net),"reason":reason,
                "observed_exit_quote_price":str(observed_exitp),
                "modeled_exit_price":str(exitp),
                "modeled_exit_slippage_per_share":str(modeled_exit_slippage),
                "exit_liquidity_mode":exit_liquidity_mode,"excursion_metrics":excursion},created_at=closed_at)
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
    return {"position_id":pid,"exit_price":str(exitp),"observed_exit_quote_price":str(observed_exitp),
        "modeled_exit_slippage_per_share":str(modeled_exit_slippage),
        "gross_pnl":str(gross),"estimated_costs":str(costs),"charge_breakdown":charge_breakdown,
        "net_pnl":str(net),"exit_liquidity_mode":exit_liquidity_mode,
        "excursion_metrics":excursion,"journal":ev}
