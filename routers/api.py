import csv,io,json,time
from decimal import Decimal, InvalidOperation
from datetime import datetime,timezone
from fastapi import APIRouter,HTTPException
from fastapi.responses import PlainTextResponse,Response,StreamingResponse
from pydantic import BaseModel,Field
from core.database import connect
from core.journal import verify_chain,append_event,append_event_in_transaction
from core.time_utils import parse_utc_datetime
from recovery.kill_switch import activate
from services.scanner import load_instrument_tick_sizes
from services.market_data import fetch_live_quotes,fetch_live_quotes_with_depth,fetch_live_depth,attach_market_depth,quality_report,validate_quote,MarketDataUnavailable,canonical_symbol,display_symbol,SECTOR_MAP,WATCHLIST,_AVAILABLE_WATCHLIST
import threading
from services.fyers_connection import get_fyers_client
from services.paper_broker import open_position,close_position,positions
from services.paper_performance import paper_performance,is_strategy_analytics_trade,is_test_or_demo_trade
from services.risk import assess_new_entry
from services.governance import register_experiment,list_experiments,DEFAULT_PARAMETERS,canonical_hash
from services.health import system_health
from services.market_intelligence import market_intelligence_snapshot
from services.release import gates
router=APIRouter()
_QUOTE_STREAM_MAX_SECONDS = 3.0

# A fresh check observes post-start WebSocket quotes without restarting the socket.
_DATA_FEED_CHECK_LOCK=threading.Lock()
_DATA_FEED_CHECK={"status":"NOT_STARTED","started_at":None,"completed_at":None,"result":None,"error":None}
_DATA_FEED_CHECK_THREAD=None
_DATA_FEED_CHECK_TIMEOUT_SECONDS=60.0


def _run_automatic_data_feed_quality_check():
    """Run one post-connect feed-quality observation outside the socket callback."""
    global _DATA_FEED_CHECK
    started_at=time.time()
    with _DATA_FEED_CHECK_LOCK:
        _DATA_FEED_CHECK={
            "status":"RUNNING","started_at":started_at,
            "completed_at":None,"result":None,"error":None,
        }
    try:
        result=data_feed_quality()
        with _DATA_FEED_CHECK_LOCK:
            _DATA_FEED_CHECK={
                "status":str(result.get("status") or "COMPLETED"),
                "started_at":started_at,"completed_at":time.time(),
                "result":result,"error":None,
            }
    except Exception as exc:
        with _DATA_FEED_CHECK_LOCK:
            _DATA_FEED_CHECK={
                "status":"FAILED","started_at":started_at,
                "completed_at":time.time(),"result":None,
                "error":type(exc).__name__,
            }


def start_automatic_data_feed_quality_check():
    """Schedule a single fresh feed-quality observation after socket recovery."""
    global _DATA_FEED_CHECK_THREAD
    with _DATA_FEED_CHECK_LOCK:
        if (_DATA_FEED_CHECK_THREAD is not None
                and _DATA_FEED_CHECK_THREAD.is_alive()):
            return False
        worker=threading.Thread(
            target=_run_automatic_data_feed_quality_check,
            name="TradingPartnerFreshDataFeedQualityCheck",
            daemon=True,
        )
        _DATA_FEED_CHECK_THREAD=worker
        worker.start()
        return True
def _candle_quality_coverage(symbols, expected_symbols, *, active_feed_generation=None):
    """Summarize candle presence, freshness and observed source continuity.

    Missing wall-clock minutes remain diagnostics; continuity is established
    from observed candle provenance and completed construction evidence.
    """
    symbols = symbols if isinstance(symbols, dict) else {}
    expected_symbols = list(expected_symbols or [])
    thresholds = {"1m": 120, "5m": 360, "15m": 960}
    result = {}
    for timeframe, max_age in thresholds.items():
        any_completed = []
        recent_valid = []
        continuous = []
        missing = {}
        for symbol in expected_symbols:
            symbol_data = symbols.get(symbol) or {}
            if not isinstance(symbol_data, dict):
                symbol_data = {}
            candle_map = symbol_data.get("candles") or {}
            frame = candle_map.get(timeframe) or {}
            if not isinstance(frame, dict):
                frame = {}
            if active_feed_generation is not None:
                try:
                    if int(frame.get("active_feed_generation") or 0) != int(active_feed_generation):
                        frame = {}
                except (TypeError, ValueError, OverflowError):
                    frame = {}
            try:
                count = int(frame.get("socket_completed_candles", frame.get("completed_candles", 0)) or 0)
            except (TypeError, ValueError, OverflowError):
                count = 0
            quality = frame.get("latest_socket_quality") or {}
            if not isinstance(quality, dict):
                quality = {}
            diagnostic = frame.get("construction_diagnostic") or {}
            if not isinstance(diagnostic, dict):
                diagnostic = {}
            if count > 0:
                any_completed.append(symbol)
            age = (frame.get("socket_latest_completed_age_seconds")
                   if frame.get("socket_latest_completed_age_seconds") is not None
                   else frame.get("latest_observed_age_seconds"))
            try:
                age_value = float(age)
            except (TypeError, ValueError, OverflowError):
                age_value = None
            recent = (
                count > 0 and age_value is not None and 0 <= age_value <= max_age
                and quality.get("price_quality") == "VALID"
                and quality.get("coverage_status") == "COMPLETE"
                and quality.get("freshness") == "FRESH"
            )
            if recent:
                recent_valid.append(symbol)
            source_provenance_ok = quality.get("source_provenance") == "OBSERVED"
            construction_ready = (
                diagnostic.get("status") == "READY"
                if timeframe in {"5m", "15m"}
                else frame.get("all_constituents_socket_observed") is True
            )
            source_ok = recent and source_provenance_ok and construction_ready
            if source_ok:
                continuous.append(symbol)
            else:
                if count <= 0:
                    reason = f"NO_OBSERVED_{timeframe.upper()}_CANDLES"
                elif diagnostic.get("status") == "BLOCKED" and diagnostic.get("reason"):
                    reason = str(diagnostic["reason"])
                elif quality.get("reasons"):
                    reason = str(quality["reasons"][0])
                elif age_value is None or age_value > max_age:
                    reason = f"COMPLETED_{timeframe.upper()}_CANDLE_NOT_RECENT"
                elif quality.get("coverage_status") != "COMPLETE":
                    reason = "CONSTITUENT_COVERAGE_INCOMPLETE"
                elif quality.get("source_provenance") != "OBSERVED":
                    reason = "CANDLE_SOURCE_PROVENANCE_NOT_OBSERVED"
                else:
                    reason = "CANDLE_CONSTRUCTION_NOT_READY"
                missing[symbol] = reason
        result[timeframe] = {
            "symbols_with_any_completed_candle": len(any_completed),
            "symbols_with_recent_valid_candle": len(recent_valid),
            "symbols_with_continuous_source": len(continuous),
            "symbols_missing_continuous_source": sorted(missing),
            "symbols_missing_continuous_source_reasons": missing,
            "continuity_definition": (
                "Observed complete candle provenance and READY construction; "
                "missing clock minutes remain diagnostics, not a standalone continuity gate."
            ),
            "maximum_recent_age_seconds": max_age,
        }
    return result


def _estimate_position_exit_costs(entry, mark, quantity, side):
 """Use the ledger's published NSE intraday charge model for monitor estimates."""
 from services.trading_costs import calculate_equity_intraday_charges
 return Decimal(calculate_equity_intraday_charges(
  entry_price=entry, exit_price=mark, quantity=quantity, side=side
 )["total_charges"])


class Trade(BaseModel):
 symbol:str=Field(min_length=1,max_length=40);side:str;quantity:int=Field(ge=1);stop_loss:str;target_price:str;strategy_managed:bool=False
class Experiment(BaseModel):
 hypothesis:str;parameters:dict;development_period:str='UNSPECIFIED';experiment_count:int=Field(ge=1,le=10000)

def _quotes_or_empty():
 try:
  # Full L2 validation is deliberately kept for explicit quote/depth checks.
  rows=fetch_live_quotes_with_depth()
  return rows,quality_report(rows)
 except (MarketDataUnavailable,ValueError) as exc:
  return [],quality_report([])|{"reason":str(exc)}

# Dashboard depth polling is isolated from the 60-second dashboard snapshot.
# One genuine FYERS depth request is allowed every 7 seconds (about 9/minute),
# leaving headroom in the shared 12/minute REST budget for quotes and other
# safety-critical services. A server-side gate also protects against multiple tabs.
_DASHBOARD_DEPTH_LOCK=threading.Lock()
_DASHBOARD_DEPTH_CURSOR=0
_DASHBOARD_DEPTH_LAST_REQUEST=0.0
_DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS=7.0

def _scanner_priority_active():
 """True while the automatic scanner owns priority for required history requests."""
 try:
  from services.research_scanner_worker import snapshot
  return str((snapshot() or {}).get("last_status") or "").upper()=="SCANNING"
 except Exception:
  return False

def _socket_diagnostics_unavailable(reason="Live socket diagnostics are unavailable."):
 return {"status":"DIAGNOSTICS_UNAVAILABLE","source":"READ_ONLY_SOCKET_SNAPSHOT","connected":None,"recovery_required":None,"last_message_at":None,"fresh_symbols":0,"items":[],"diagnostic_snapshot_available":False,"socket_lock_acquired":False,"reason":reason,"entry_authorized":False,"live_orders_enabled":False}

def _socket_diagnostics_snapshot():
 """Publish one existing read-only socket snapshot to diagnostics consumers."""
 try:
  from services.fyers_data_socket import snapshot as socket_snapshot
  source=socket_snapshot()
  if not isinstance(source,dict):
   raise TypeError("INVALID_SOCKET_SNAPSHOT")
  symbol_health=source.get("symbol_health") or {}
  per_symbol=[
   {"symbol":symbol,**dict(details)}
   for symbol,details in symbol_health.items()
   if isinstance(details,dict)
  ]
  socket_payload={**source,"per_symbol":per_symbol}
  transport={
   "status":source.get("status"),
   "connected":source.get("connected"),
   "recovery_required":source.get("recovery_required"),
   "reconnect_gap_detected":source.get("reconnect_gap_detected"),
   "local_queue_data_gap":source.get("local_queue_data_gap"),
   "depth_queue_data_gap":source.get("depth_queue_data_gap"),
   "feed_generation":source.get("feed_generation"),
   "last_error":source.get("last_error"),
  }
  return {
   "status":source.get("status") or "UNKNOWN",
   "source":"FYERS_READ_ONLY_SOCKET_SNAPSHOT",
   "transport_status":source.get("status"),
   "transport_connected":source.get("connected"),
   "connected":source.get("connected"),
   "recovery_required":source.get("recovery_required"),
   "reconnect_gap_detected":source.get("reconnect_gap_detected"),
   "local_queue_data_gap":source.get("local_queue_data_gap"),
   "last_message_at":source.get("last_transport_callback_at"),
   "fresh_symbols":source.get("fresh_symbols",0),
   "symbols_expected":len(per_symbol),
   "symbols": [item["symbol"] for item in per_symbol],
   "candle_construction_progress":source.get("candle_build_progress") or {},
   "candle_validation":source.get("candle_validation") or {},
   "feed_diagnostics":{"transport":transport,"socket":socket_payload},
   "diagnostic_snapshot_available":True,
   "socket_lock_acquired":True,
   "reason":"Read-only diagnostics snapshot; this data does not authorize entries or live orders.",
   "entry_authorized":False,
   "live_orders_enabled":False,
  }
 except Exception as exc:
  return _socket_diagnostics_unavailable(
   "Socket diagnostics snapshot failed: "+type(exc).__name__
  )

# Dashboard quote and depth consumers read only the detached Quote Snapshot Store.
# No dashboard request dispatches FYERS REST or mutates socket/candle state.
_DASHBOARD_INDEX_SYMBOLS=("NSE:NIFTY50-INDEX","NSE:INDIAVIX-INDEX")

def _unavailable_dashboard_rows(symbols, reason):
 return [{"symbol":display_symbol(symbol),"fyers_symbol":symbol,"ltp":None,
          "quote_fresh":False,"quote_valid":False,"entry_eligible":False,
          "source":"FYERS_QUOTE_SNAPSHOT_STORE_UNAVAILABLE","quality_reasons":[reason],
          "entry_rejection_reasons":[reason]} for symbol in symbols]

def _age_dashboard_quote_rows(rows, now_epoch):
 aged=[]
 for source in rows:
  row=dict(source)
  received=row.get("response_received_at") or row.get("snapshot_received_at")
  try: age=max(0.0,now_epoch-float(received))
  except (TypeError,ValueError,OverflowError): age=None
  row["snapshot_age_seconds"]=round(age,3) if age is not None else None
  row["quote_fresh"]=age is not None and age<=15.0
  if not row["quote_fresh"]:
   row["entry_eligible"]=False
  aged.append(row)
 return aged

def _dashboard_quote_quality(symbol, quote, *, now=None):
 """Validate equities as executable quotes and indices as LTP-only observations."""
 from services.market_data import validate_quote, quote_age_seconds
 from datetime import datetime, timezone
 import math
 current = datetime.now(timezone.utc) if now is None else now
 if symbol in _DASHBOARD_INDEX_SYMBOLS:
  observation = quote.get("observation_timestamp") or quote.get("exchange_feed_time")
  observation_age = quote_age_seconds(observation, now=current)
  snapshot_age = quote_age_seconds(quote.get("received_at"), now=current)
  try:
   ltp = float(quote.get("ltp") or 0)
   positive_ltp = math.isfinite(ltp) and ltp > 0
  except (TypeError, ValueError, OverflowError):
   positive_ltp = False
  fresh = (observation_age is not None and 0 <= observation_age <= 15
           and snapshot_age is not None and 0 <= snapshot_age <= 15)
  return {
   "quote_fresh": fresh, "quote_valid": False, "entry_eligible": False,
   "spread_pct": None, "last_trade_age_seconds": observation_age,
   "snapshot_age_seconds": snapshot_age,
   "breadth_valid": bool(positive_ltp and fresh),
   "quality_reasons": [] if fresh else ["INDEX_OBSERVATION_STALE_OR_UNAVAILABLE"],
   "entry_rejection_reasons": ["INDEX_NOT_EXECUTABLE"],
  }
 check = validate_quote(
  bid=quote.get("bid"), ask=quote.get("ask"), ltp=quote.get("ltp"),
  volume=quote.get("volume"), timestamp=quote.get("last_trade_timestamp"),
  received_at=quote.get("received_at"), now=current, max_age_seconds=15,
 )
 try:
  ltp = float(quote.get("ltp") or 0)
  breadth_valid = math.isfinite(ltp) and ltp > 0 and check.get("quote_fresh") is True
 except (TypeError, ValueError, OverflowError):
  breadth_valid = False
 return {**check, "breadth_valid": breadth_valid}


def _dashboard_quote_snapshot():
 """Build dashboard quotes only from the canonical detached socket quote store."""
 from services.quote_snapshot_store import read_quotes, snapshot as store_snapshot
 from services.market_data import validate_quote
 from datetime import datetime, timezone
 import math
 symbols=list(WATCHLIST.values())
 indices=list(_DASHBOARD_INDEX_SYMBOLS)
 expected=symbols+indices
 stored=read_quotes(expected,max_age_seconds=15)
 store=store_snapshot()
 now=datetime.now(timezone.utc)
 by_symbol={}
 missing=[]
 for symbol in expected:
  quote=stored.get(symbol)
  if not quote:
   missing.append(symbol)
   continue
  quality=_dashboard_quote_quality(symbol,quote,now=now)
  breadth_valid=quality.get("breadth_valid") is True
  by_symbol[symbol]={
   "symbol":display_symbol(symbol),"fyers_symbol":symbol,
   "ltp":quote.get("ltp"),"bid":quote.get("bid"),"ask":quote.get("ask"),
   "open":quote.get("open"),"high":quote.get("high"),"low":quote.get("low"),
   "previous_close":quote.get("previous_close"),"change":quote.get("change"),
   "change_pct":quote.get("change_pct"),"volume":quote.get("volume"),
   "timestamp":quote.get("last_trade_timestamp") or quote.get("observation_timestamp"),
   "last_trade_timestamp":quote.get("last_trade_timestamp"),
   "snapshot_received_at":quote.get("received_at"),
   "snapshot_age_seconds":quality.get("snapshot_age_seconds"),
   "last_trade_age_seconds":quality.get("last_trade_age_seconds"),
   "quote_fresh":quality.get("quote_fresh") is True,
   "quote_valid":quality.get("quote_valid") is True,
   "entry_eligible":False,"breadth_valid":breadth_valid,
   "breadth_fresh":quality.get("quote_fresh") is True,
   "depth_valid":False,"depth_fresh":False,"depth_status":"NOT_CHECKED",
   "depth_source":None,"source":"FYERS_QUOTE_SNAPSHOT_STORE",
   "upstream_source":"FYERS_DATA_SOCKET",
   "quality_reasons":quality.get("quality_reasons",[]),
   "entry_rejection_reasons":quality.get("entry_rejection_reasons",[]),
  }
 equities=[by_symbol.get(symbol) for symbol in symbols]
 index_rows=[by_symbol.get(symbol) for symbol in indices]
 equities=[row for row in equities if row is not None]
 index_rows=[row for row in index_rows if row is not None]
 error=None
 if store.get("worker_alive") is not True:
  error=store.get("last_error") or "QUOTE_SNAPSHOT_STORE_NOT_RUNNING"
 elif missing:
  error="QUOTE_SNAPSHOT_MISSING_SYMBOLS:"+str(len(missing))
 equities.extend(_unavailable_dashboard_rows(
  [symbol for symbol in symbols if symbol not in by_symbol],
  error or "QUOTE_SNAPSHOT_MISSING"))
 index_rows.extend(_unavailable_dashboard_rows(
  [symbol for symbol in indices if symbol not in by_symbol],
  error or "QUOTE_SNAPSHOT_MISSING"))
 return (_age_dashboard_quote_rows(equities,time.time()),
         _age_dashboard_quote_rows(index_rows,time.time()),error)

def _next_dashboard_depth_symbol():
 """Return one fair round-robin symbol, enforcing a process-wide 7s cadence."""
 global _DASHBOARD_DEPTH_CURSOR,_DASHBOARD_DEPTH_LAST_REQUEST
 symbols=list(WATCHLIST.values())
 if not symbols:
  return None,0.0
 with _DASHBOARD_DEPTH_LOCK:
  now=__import__("time").monotonic()
  wait=max(0.0,_DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS-(now-_DASHBOARD_DEPTH_LAST_REQUEST))
  if wait>0:
   return None,round(wait,2)
  symbol=symbols[_DASHBOARD_DEPTH_CURSOR%len(symbols)]
  _DASHBOARD_DEPTH_CURSOR=(_DASHBOARD_DEPTH_CURSOR+1)%len(symbols)
  _DASHBOARD_DEPTH_LAST_REQUEST=now
  return symbol,0.0

@router.get('/quotes/depth/next')
def next_dashboard_depth():
 """Return one detached depth-store row; never dispatch REST or touch socket internals."""
 if _scanner_priority_active():
  return {"status":"THROTTLED","retry_after_seconds":None,"item":None,
   "reason":"SCANNER_REST_PRIORITY",
   "entry_authorized":False,"live_orders_enabled":False}
 symbol,wait=_next_dashboard_depth_symbol()
 if symbol is None:
  return {"status":"THROTTLED","retry_after_seconds":wait,"item":None,
   "reason":"Dashboard depth rotation is rate-limited.",
   "entry_authorized":False,"live_orders_enabled":False}
 try:
  from services.quote_snapshot_store import read_depths
  depth=read_depths([symbol],max_age_seconds=15).get(symbol)
 except Exception as exc:
  return {"status":"UNAVAILABLE","retry_after_seconds":_DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS,
   "item":None,"reason":"QUOTE_SNAPSHOT_DEPTH_STORE_UNAVAILABLE:"+type(exc).__name__,
   "entry_authorized":False,"live_orders_enabled":False}
 if not depth or depth.get("valid") is not True:
  return {"status":"WAITING_FOR_DEPTH","retry_after_seconds":_DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS,
   "item":{"symbol":display_symbol(symbol),"fyers_symbol":symbol,"depth_valid":False},
   "reason":"No fresh validated socket depth is available for this symbol.",
   "entry_authorized":False,"live_orders_enabled":False}
 return {"status":"VALID","retry_after_seconds":_DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS,
  "item":{"symbol":display_symbol(symbol),"fyers_symbol":symbol,
   "bid":depth.get("bid"),"ask":depth.get("ask"),
   "bid_levels":depth.get("bids",[]),"ask_levels":depth.get("asks",[]),
   "bid_top_qty":depth.get("bid_size"),"ask_top_qty":depth.get("ask_size"),
   "received_at":depth.get("received_at"),"depth_source":"FYERS_DEPTH_SOCKET",
   "depth_valid":True,"depth_fresh":True},
  "reason":None,"entry_authorized":False,"live_orders_enabled":False}

@router.get('/config/universe')
def stock_universe_configuration():
 """Return configured equities and separately counted index subscriptions."""
 from services.market_data import _AVAILABLE_WATCHLIST, STOCK_UNIVERSE_SIZE, WATCHLIST
 from core.config import configured_stock_universe_size
 raw = configured_stock_universe_size()
 return {"universe_name": "NIFTY 50", "configured_equity_count": STOCK_UNIVERSE_SIZE,
  "available_equity_count": len(_AVAILABLE_WATCHLIST), "equity_symbols": list(WATCHLIST.keys()),
  "index_symbols": ["NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"],
  "expected_total_subscriptions": STOCK_UNIVERSE_SIZE + 2,
  "configuration_source": "PROJECT_DOTENV" if raw is not None and str(raw).strip() else "PROCESS_ENV_OR_DEFAULT",
  "paper_only": True, "live_orders_enabled": False, "entry_authorized": False}


@router.get('/data-feed/quality')
def data_feed_quality():
 """Combine socket transport health with Candle Store-owned feed readiness."""
 snapshot = _socket_diagnostics_snapshot()
 feed = ((snapshot.get("feed_diagnostics") or {}).get("socket") or {})
 # The Data Feed Quality page polls this endpoint, so publish the rolling
 # worker and its history-seed diagnostics on the same read-only payload.
 # These snapshots read worker-owned state and do not touch socket/candle locks.
 try:
  from services.rolling_indicators import snapshot as rolling_indicator_snapshot
  rolling_indicators = rolling_indicator_snapshot()
 except Exception as exc:
  rolling_indicators = {
   "status": "DIAGNOSTICS_UNAVAILABLE",
   "worker_alive": False,
   "symbols": {},
   "reason": "ROLLING_INDICATOR_SNAPSHOT_FAILED:" + type(exc).__name__,
  }
 try:
  from services.scanner_history_preload import snapshot as rolling_history_preload_snapshot
  rolling_history_preload = rolling_history_preload_snapshot()
 except Exception as exc:
  rolling_history_preload = {
   "status": "DIAGNOSTICS_UNAVAILABLE",
   "worker_alive": False,
   "symbols": {},
   "reason": "ROLLING_HISTORY_PRELOAD_SNAPSHOT_FAILED:" + type(exc).__name__,
  }
 try:
  from services.quote_snapshot_store import snapshot as quote_snapshot_store_snapshot
  quote_snapshot_store = quote_snapshot_store_snapshot()
 except Exception as exc:
  quote_snapshot_store = {
   "status": "DIAGNOSTICS_UNAVAILABLE", "worker_alive": False,
   "symbols_expected": len(WATCHLIST), "symbols_fresh": 0,
   "reason": "QUOTE_SNAPSHOT_STORE_SNAPSHOT_FAILED:" + type(exc).__name__,
  }
 rolling_universe = sorted(set(
  list(WATCHLIST.values()) + list(_DASHBOARD_INDEX_SYMBOLS)
  + list((rolling_indicators.get("symbols") or {}).keys())
  + list((rolling_history_preload.get("symbols") or {}).keys())
 ))
 expected = list(WATCHLIST.values()) + list(_DASHBOARD_INDEX_SYMBOLS)
 required_15m = list(WATCHLIST.values()) + ["NSE:NIFTY50-INDEX"]
 try:
  from monitoring.market_data_audit import audit_socket_feed
  audit = audit_socket_feed(
   feed, expected_symbols=expected, required_15m_symbols=required_15m,
   required_trade_symbols=list(WATCHLIST.values()), now_epoch=time.time(),
  )
 except Exception as exc:
  audit = {"status":"DEGRADED","reason":"FEED_AUDIT_FAILED:"+type(exc).__name__}
 store = feed.get("candle_store") if isinstance(feed.get("candle_store"),dict) else {}
 reasons = []
 if audit.get("status") != "VALID":
  reasons.append("TRANSPORT_OR_QUOTE_AUDIT_DEGRADED")
 if store.get("status") != "RUNNING" or store.get("worker_alive") is not True:
  reasons.append("CANDLE_STORE_NOT_RUNNING")
 if store.get("overflow_latched") is True:
  reasons.append("CANDLE_STORE_PUBLICATION_OVERFLOW_REQUIRES_RECONCILIATION")
 if store.get("last_error"):
  reasons.append("CANDLE_STORE_WRITER_ERROR")
 if int(store.get("queue_depth") or 0) > 1024:
  reasons.append("CANDLE_STORE_BACKLOG_EXCESSIVE")
 missing_5m = list(audit.get("symbols_missing_live_5m") or [])
 missing_15m = list(audit.get("symbols_missing_15m") or [])
 candle_build_progress = (
  feed.get("candle_build_progress")
  if isinstance(feed.get("candle_build_progress"), dict) else {}
 )
 initial_15m_builder_pass_complete = candle_build_progress.get("initial_15m_builder_pass_complete") is True
 symbol_health = feed.get("symbol_health") if isinstance(feed.get("symbol_health"), dict) else {}
 required_15m_symbols = [symbol for symbol in expected if symbol != "NSE:INDIAVIX-INDEX"]
 active_generation = int(feed.get("feed_generation") or 0)
 successful_initial_15m_symbols = []
 for symbol in required_15m_symbols:
  symbol_row = symbol_health.get(symbol) if isinstance(symbol_health.get(symbol), dict) else {}
  frame = ((symbol_row.get("candles") or {}).get("15m") or {})
  quality = frame.get("latest_socket_quality") if isinstance(frame.get("latest_socket_quality"), dict) else {}
  diagnostic = frame.get("construction_diagnostic") if isinstance(frame.get("construction_diagnostic"), dict) else {}
  if (int(frame.get("socket_completed_candles") or 0) > 0
      and int(frame.get("active_feed_generation") or 0) == active_generation > 0
      and quality.get("price_quality") == "VALID"
      and quality.get("coverage_status") == "COMPLETE"
      and quality.get("freshness") == "FRESH"
      and frame.get("all_constituents_socket_observed") is True
      and diagnostic.get("status") == "READY"):
   successful_initial_15m_symbols.append(symbol)
 initial_15m_complete = initial_15m_builder_pass_complete and bool(successful_initial_15m_symbols)
 if not initial_15m_builder_pass_complete:
  reasons.append("INITIAL_15M_BUILDER_PASS_NOT_COMPLETE")
 elif not successful_initial_15m_symbols:
  reasons.append("NO_SUCCESSFUL_INITIAL_15M_CONSTRUCTION")
 # This is only a global initial-builder-pass milestone. Candle availability,
 # freshness, integrity and provenance remain per-symbol candidate gates.
 store_ok = (
  store.get("status") == "RUNNING"
  and store.get("worker_alive") is True
  and store.get("overflow_latched") is not True
  and int(store.get("queue_depth") or 0) <= 1024
  and not store.get("last_error")
 )
 quote_store_ok = (
  quote_snapshot_store.get("universe_loaded") is True
  and quote_snapshot_store.get("worker_alive") is True
  and int(quote_snapshot_store.get("symbols_fresh") or 0) > 0
 )
 if not quote_store_ok:
  reasons.append("QUOTE_SNAPSHOT_STORE_NOT_READY")
 scanner_valid = (
  audit.get("status") == "VALID"
  and store_ok
  and quote_store_ok
  and initial_15m_complete
 )
 # Publish the timeframe-specific coverage expected by the Data Feed page.
 # This is derived from the detached Candle Store-backed symbol snapshot.
 health = feed.get("symbol_health") if isinstance(feed.get("symbol_health"), dict) else {}
 coverage_input = {
  symbol: {"candles": (details.get("candles") or {})}
  for symbol, details in health.items() if isinstance(details, dict)
 }
 coverage_by_timeframe = _candle_quality_coverage(
  coverage_input, expected, active_feed_generation=feed.get("feed_generation"),
 )
 for timeframe, row in coverage_by_timeframe.items():
  row["symbols_with_price_valid_candle"] = row.get("symbols_with_recent_valid_candle", 0)
  row["symbols_with_source_valid_candle"] = row.get("symbols_with_continuous_source", 0)
  row["feed_valid_required_symbols"] = len(expected)
 candle_missing_symbols = {
  timeframe: list((row or {}).get("symbols_missing_continuous_source") or [])
  for timeframe, row in coverage_by_timeframe.items()
 }
 try:
  from services.scanner_data_preparation import readiness_snapshot
  data_preparation = readiness_snapshot(
   list(WATCHLIST.values()), now_epoch=time.time(),
   active_feed_generation=active_generation,
  )
 except Exception as exc:
  data_preparation = {
   "status": "DIAGNOSTICS_UNAVAILABLE",
   "symbols_expected": len(WATCHLIST),
   "symbols_prepared": 0,
   "symbols_ready": [],
   "symbols_with_stage_failures": {},
   "per_symbol": {},
   "global_gate": False,
   "reason": "SCANNER_PREPARATION_SNAPSHOT_FAILED:" + type(exc).__name__,
  }
 snapshot.update({
  "status": "VALID" if scanner_valid else "DEGRADED",
  "scanner_feed_status": "VALID" if scanner_valid else "DEGRADED",
  "scanner_pipeline_status": "VALID" if scanner_valid else "DEGRADED",
  "scanner_feed_scope": "GLOBAL_TRANSPORT_AND_PIPELINE_HEALTH_ONLY",
  "live_feed_status": "VALID" if scanner_valid else "DEGRADED",
  "scanner_feed_reason": None if scanner_valid else "; ".join(reasons or ["CANDLE_STORE_FEED_NOT_READY"]),
  "feed_audit": audit,
  "scanner_feed_audit": audit,
  "candle_store": store,
  "rolling_indicators": rolling_indicators,
  "rolling_indicator_universe": rolling_universe,
  "rolling_history_preload": rolling_history_preload,
  "quote_snapshot_store": quote_snapshot_store,
  "data_preparation": data_preparation,
  "scanner_expected_symbols": len(expected),
  "initial_15m_builder_pass_complete": initial_15m_builder_pass_complete,
  "initial_15m_successful_symbols": successful_initial_15m_symbols,
  "initial_15m_successful_symbol_count": len(successful_initial_15m_symbols),
  "initial_15m_builder_pass_completed_at": candle_build_progress.get("initial_15m_builder_pass_completed_at"),
  "initial_15m_construction_complete": candle_build_progress.get("initial_15m_construction_complete") is True,
  "initial_15m_construction_completed_at": candle_build_progress.get("initial_15m_construction_completed_at"),
  "initial_15m_symbols_missing": list(candle_build_progress.get("initial_15m_symbols_missing") or []),
  "candle_quality_coverage": {
   "symbols_expected": len(expected),
   "symbols_with_live_5m": len(expected) - len(missing_5m),
   "symbols_missing_live_5m": missing_5m,
   "symbols_required_15m": len(required_15m),
   "symbols_with_live_15m": len(required_15m) - len(missing_15m),
   "symbols_missing_live_15m": missing_15m,
   **coverage_by_timeframe,
   "by_timeframe": coverage_by_timeframe,
  },
  "candle_missing_symbols": candle_missing_symbols,
  "entry_authorized": False,
  "live_orders_enabled": False,
 })
 return snapshot


@router.post('/data-feed/quality/start')
def start_data_feed_quality_check():
 """Start a bounded read-only refresh of the current Data Feed Quality snapshot."""
 started = start_automatic_data_feed_quality_check()
 with _DATA_FEED_CHECK_LOCK:
  state = dict(_DATA_FEED_CHECK)
  worker_alive = bool(
   _DATA_FEED_CHECK_THREAD is not None
   and _DATA_FEED_CHECK_THREAD.is_alive()
  )
 status = "RUNNING" if worker_alive or (
  started and str(state.get("status") or "NOT_STARTED") == "NOT_STARTED"
 ) else str(state.get("status") or "NOT_STARTED")
 return {
  "status": status,
  "started": started,
  "expected_symbols": len(WATCHLIST) + len(_DASHBOARD_INDEX_SYMBOLS),
  "started_at": state.get("started_at"),
  "completed_at": state.get("completed_at"),
  "message": (
   "Fresh Data Feed Quality observation started."
   if started else "A fresh Data Feed Quality observation is already running."
   if worker_alive else "Fresh Data Feed Quality observation completed; refresh the diagnostics snapshot."
  ),
  "entry_authorized": False,
  "live_orders_enabled": False,
 }


@router.get('/dashboard')
def dashboard():
 quotes,market_indices,quote_error=_dashboard_quote_snapshot()
 data_quality=_socket_diagnostics_unavailable()
 from services.candle_store import diagnostics as candle_store_diagnostics
 store_diagnostics=candle_store_diagnostics(
  expected_symbols=list(WATCHLIST.values())+list(_DASHBOARD_INDEX_SYMBOLS)
 )
 store_per_symbol=store_diagnostics.get("per_symbol") or {}
 data_quality["candle_store"]=store_diagnostics
 data_quality["source"]="CANDLE_STORE_READ_ONLY"
 data_quality["candle_diagnostics_source"]="CANDLE_STORE_READ_ONLY"
 data_quality["candle_diagnostics_available"]=True
 data_quality["socket_lock_acquired"]=False
 data_quality["per_symbol"]=store_per_symbol
 data_quality["symbols"]=list(store_per_symbol)
 data_quality["symbols_expected"]=store_diagnostics.get("symbols_expected",0)
 data_quality["fresh_symbols"]=sum(
  1 for frames in store_per_symbol.values()
  if frames.get("5m",{}).get("socket_completed_candles",0)>0
  and isinstance(frames.get("5m",{}).get("socket_latest_completed_age_seconds"),(int,float))
  and frames.get("5m",{}).get("socket_latest_completed_age_seconds")<=360
 )
 data_quality["items"]=[
  {"symbol":symbol,"candles":frames}
  for symbol,frames in store_per_symbol.items()
 ]
 coverage_input={symbol:{"candles":frames} for symbol,frames in store_per_symbol.items()}
 detailed_coverage=_candle_quality_coverage(coverage_input,list(WATCHLIST.values()))
 data_quality["candle_quality_coverage"]={
  "symbols_expected":len(WATCHLIST),
  "symbols_with_live_5m":detailed_coverage["5m"]["symbols_with_continuous_source"],
  "symbols_missing_live_5m":detailed_coverage["5m"]["symbols_missing_continuous_source"],
  "symbols_required_15m":len(WATCHLIST),
  "symbols_with_live_15m":detailed_coverage["15m"]["symbols_with_continuous_source"],
  "symbols_missing_live_15m":detailed_coverage["15m"]["symbols_missing_continuous_source"],
  "by_timeframe":detailed_coverage,
 }
 data_quality.update({
  "stock_universe":{"equity_symbols":list(WATCHLIST.keys()),
   "configured_equity_count":len(WATCHLIST),"equity_symbols_expected":len(WATCHLIST),
   "equity_symbols_returned":len(quotes),"index_symbols":list(_DASHBOARD_INDEX_SYMBOLS)},
  "equity_universe_size":len(WATCHLIST),"equity_symbols_expected":len(WATCHLIST),
  "equity_symbols_returned":len(quotes),"quote_snapshot_source":"FYERS_REST",
  "quote_snapshot_error":quote_error,"entry_authorized":False})
 intelligence=market_intelligence_snapshot()
 regime=intelligence.get("regime",{"regime":"UNKNOWN","entries_allowed":False,"reason":"MARKET_INTELLIGENCE_UNAVAILABLE"})
 return {'mode':'LOCAL_DEV_ONLY / PAPER','live_orders_enabled':False,'quotes':quotes,'market_indices':market_indices,'data_quality':data_quality,'positions':positions(),'performance':paper_performance(),'regime':regime,'market_session':intelligence.get("market_session"),'market_intelligence_source':intelligence.get("source"),'entry_authorized':False,'health':system_health(quotes),'journal':verify_chain(),'config_hash':canonical_hash(DEFAULT_PARAMETERS)}

@router.get('/paper/monitor')
def paper_trade_monitor():
 from services.paper_guardian_worker import snapshot as guardian_snapshot
 from services.candle_store import diagnostics as candle_store_diagnostics, read_candles
 from services.paper_performance import is_test_or_demo_trade
 opened=[p for p in positions() if p['status']=='OPEN' and not is_test_or_demo_trade(p)]
 guardian_state=guardian_snapshot()
 symbols=list(dict.fromkeys(str(p.get("symbol") or "") for p in opened if p.get("symbol")))
 store_state=candle_store_diagnostics(expected_symbols=symbols)
 store_ok=(
  store_state.get("status")=="RUNNING"
  and store_state.get("worker_alive") is True
  and store_state.get("overflow_latched") is not True
  and int(store_state.get("queue_depth") or 0)<=1024
 )
 unavailable=[{"position_id":p.get("position_id"),"symbol":p.get("symbol"),"reason":"LIVE_MARK_UNAVAILABLE_IN_LOCK_ISOLATED_MODE"} for p in opened]
 result=[]
 now=time.time()
 for position in opened:
  symbol=str(position.get("symbol") or "")
  candles=read_candles(symbol,1,limit=60) if symbol else []
  latest=candles[-1] if candles else None
  age=round(now-(int(latest["timestamp"])+60),1) if latest else None
  result.append({
   **position,"current_price":None,"quote_source":"UNAVAILABLE",
   "unrealized_gross_pnl":None,"estimated_exit_costs":None,
   "unrealized_net_pnl":None,"target_progress_pct":0,
   "distance_to_stop_pct":None,"distance_to_target_pct":None,
   "chart_candles":candles,"chart_interval":"1m",
   "chart_source":"CANDLE_STORE_READ_ONLY",
   "chart_status":"AVAILABLE" if candles and store_ok else "STORE_DEGRADED" if not store_ok else "WAITING_FOR_CANDLE_STORE",
   "chart_last_tick_age_seconds":None,"chart_last_candle_age_seconds":age,
  })
 return {
  "source":"CANDLE_STORE_READ_ONLY","data_access":"READ_ONLY_CANDLE_STORE",
  "refresh_interval_seconds":5,"positions":result,
  "unavailable_positions":unavailable,
  "management_actions":guardian_state.get("last_actions") or [],
  "management_actions_cycle_at":guardian_state.get("last_cycle_at"),
  "management_actions_cycles_completed":guardian_state.get("cycles_completed",0),
  "management_actions_worker_status":guardian_state.get("status","STOPPED"),
  "guardian_risk_snapshot_status":guardian_state.get("risk_snapshot_status"),
  "guardian_risk_thread_alive":guardian_state.get("risk_thread_alive"),
  "guardian_risk_snapshot_at":guardian_state.get("risk_snapshot_at"),
  "guardian_risk_snapshot_age_seconds":(
   max(0.0,round(time.time()-float(guardian_state.get("risk_snapshot_at")),1))
   if guardian_state.get("risk_snapshot_at") is not None else None),
  "guardian_peak_equity":guardian_state.get("peak_equity"),
  "guardian_peak_drawdown_pct":guardian_state.get("peak_drawdown_pct"),
  "guardian_peak_drawdown_active":guardian_state.get("peak_drawdown_active"),
  "guardian_risk_snapshot_error":guardian_state.get("risk_snapshot_error"),
  "chart_feed":{
   "source":"CANDLE_STORE_READ_ONLY","interval":"1m","connected":None,
   "store_status":store_state.get("status"),
   "store_worker_alive":store_state.get("worker_alive"),
   "store_queue_depth":store_state.get("queue_depth"),
   "overflow_latched":store_state.get("overflow_latched"),
   "socket_lock_acquired":False,"read_only":True,"live_orders_enabled":False,
  },
 }


@router.get('/paper/candles')
def paper_candle_monitor(interval: int = 1, limit: int = 100):
 from services.candle_store import diagnostics as candle_store_diagnostics, read_candles
 from services.paper_performance import is_test_or_demo_trade
 if interval not in (1,5,15): interval=1
 limit=max(1,min(500,int(limit)))
 opened=[p for p in positions() if p.get("status")=="OPEN" and not is_test_or_demo_trade(p)]
 symbols=list(dict.fromkeys(str(p.get("symbol") or "") for p in opened if p.get("symbol")))
 store_state=candle_store_diagnostics(expected_symbols=symbols)
 store_ok=(
  store_state.get("status")=="RUNNING"
  and store_state.get("worker_alive") is True
  and store_state.get("overflow_latched") is not True
  and int(store_state.get("queue_depth") or 0)<=1024
 )
 rows={}
 now=time.time()
 for position in opened:
  symbol=str(position.get("symbol") or "")
  candles=read_candles(symbol,interval,limit=limit) if symbol else []
  latest=candles[-1] if candles else None
  age=round(now-(int(latest["timestamp"])+interval*60),1) if latest else None
  rows[position["position_id"]]={
   "position":{key:position.get(key) for key in ("position_id","symbol","side","quantity","entry_price","stop_loss","initial_stop_loss","target_price","status","opened_at")},
   "candles":candles,
   "status":"AVAILABLE" if candles and store_ok else "STORE_DEGRADED" if not store_ok else "WAITING_FOR_CANDLE_STORE",
   "last_tick_age_seconds":None,
   "latest_completed_age_seconds":age,
  }
 return {
  "source":"CANDLE_STORE_READ_ONLY","interval":str(interval)+"m",
  "interval_minutes":interval,"data_access":"READ_ONLY_CANDLE_STORE",
  "connected":None,"socket_lock_acquired":False,"read_only":True,
  "store_status":store_state.get("status"),
  "store_worker_alive":store_state.get("worker_alive"),
  "store_queue_depth":store_state.get("queue_depth"),
  "overflow_latched":store_state.get("overflow_latched"),
  "live_orders_enabled":False,"positions":rows,
 }


@router.get('/analytics')
def strategy_analytics():
    """Explain realized outcomes using persisted strategy-entry and exit journal events."""
    from collections import defaultdict
    from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

    with connect() as db:
        trades = [dict(r) for r in db.execute(
            "SELECT * FROM positions WHERE status='CLOSED' ORDER BY closed_at"
        )]
        events = [dict(r) for r in db.execute(
            "SELECT event_type,payload,created_at FROM journal "
            "WHERE event_type IN ('STRATEGY_PAPER_ENTRY','PAPER_POSITION_CLOSED',"
            "'STRATEGY_SCAN_DECISION','STRATEGY_SCAN_SUMMARY') ORDER BY seq"
        )]

    entry_by_id = {}
    exit_by_id = {}
    decisions = []
    for event in events:
        try:
            payload = json.loads(event["payload"])
        except (TypeError, ValueError):
            continue
        position_id = payload.get("position_id")
        if event["event_type"] == "STRATEGY_PAPER_ENTRY" and position_id:
            entry_by_id[position_id] = payload
        elif event["event_type"] == "PAPER_POSITION_CLOSED" and position_id:
            exit_by_id[position_id] = payload
        elif event["event_type"] in {"STRATEGY_SCAN_DECISION", "STRATEGY_SCAN_SUMMARY"}:
            payload.setdefault("created_at", event.get("created_at"))
            decisions.append(payload)

    def decimal_value(value):
        try:
            result = Decimal(str(value))
        except (InvalidOperation, TypeError, ValueError):
            return None
        return result if result.is_finite() else None

    def rounded(value, places="0.01"):
        return float(value.quantize(Decimal(places), rounding=ROUND_HALF_UP))

    enriched = []
    invalid_pnl_count = 0
    for trade in trades:
        entry = entry_by_id.get(trade["position_id"], {})
        exit_event = exit_by_id.get(trade["position_id"], {})
        pnl = decimal_value(trade.get("net_pnl"))
        if pnl is None:
            invalid_pnl_count += 1
            continue
        row = {
            "position_id": trade["position_id"], "symbol": trade["symbol"],
            "side": trade["side"], "net_pnl": float(pnl), "_net_pnl_decimal": pnl,
            "outcome": "WIN" if pnl > 0 else "LOSS" if pnl < 0 else "BREAKEVEN",
            "exit_reason": exit_event.get("reason", "UNKNOWN_OR_LEGACY"),
            "strategy_managed": bool(trade.get("strategy_managed")),
            "opened_at": trade.get("opened_at"), "closed_at": trade.get("closed_at"),
            "score": decimal_value(entry.get("score")),
            "module_scores": entry.get("module_scores") if isinstance(entry.get("module_scores"), dict) else {},
            "indicators": entry.get("indicators") if isinstance(entry.get("indicators"), dict) else {},
        }
        row["score"] = float(row["score"]) if row["score"] is not None else None
        row["trade_class"] = (
            "TEST/DEMO" if is_test_or_demo_trade(row)
            else "STRATEGY" if is_strategy_analytics_trade(row)
            else "MANUAL / LEGACY"
        )
        enriched.append(row)

    strategy_trades = [trade for trade in enriched if is_strategy_analytics_trade(trade)]
    excluded_trades = [trade for trade in enriched if not is_strategy_analytics_trade(trade)]
    modules = defaultdict(lambda: {
        "samples": 0, "wins": 0, "losses": 0, "breakeven": 0,
        "score_sum": Decimal("0"), "win_score_sum": Decimal("0"),
        "loss_score_sum": Decimal("0"),
    })
    for trade in strategy_trades:
        for name, raw_score in trade["module_scores"].items():
            score = decimal_value(raw_score)
            if score is None:
                continue
            module = modules[str(name)]
            module["samples"] += 1
            module["score_sum"] += score
            if trade["outcome"] == "WIN":
                module["wins"] += 1
                module["win_score_sum"] += score
            elif trade["outcome"] == "LOSS":
                module["losses"] += 1
                module["loss_score_sum"] += score
            else:
                module["breakeven"] += 1

    module_rows = []
    for name, module in sorted(modules.items()):
        samples = module["samples"]
        module_rows.append({
            "module": name, "samples": samples, "wins": module["wins"],
            "losses": module["losses"], "breakeven": module["breakeven"],
            "average_score": rounded(module["score_sum"] / samples) if samples else None,
            "average_score_winners": rounded(module["win_score_sum"] / module["wins"]) if module["wins"] else None,
            "average_score_losers": rounded(module["loss_score_sum"] / module["losses"]) if module["losses"] else None,
            "win_rate": rounded(Decimal(module["wins"]) / samples * 100) if samples else None,
            "win_rate_basis": "wins / all module samples, including breakeven",
        })

    def group_stats(key):
        groups = defaultdict(lambda: {
            "trades": 0, "wins": 0, "losses": 0, "breakeven": 0,
            "net_pnl": Decimal("0"),
        })
        for trade in strategy_trades:
            group = groups[str(trade.get(key) or "UNKNOWN")]
            group["trades"] += 1
            group["net_pnl"] += trade["_net_pnl_decimal"]
            outcome_key = {"WIN": "wins", "LOSS": "losses", "BREAKEVEN": "breakeven"}[trade["outcome"]]
            group[outcome_key] += 1
        result = []
        for name, group in sorted(groups.items()):
            result.append({
                "name": name, "trades": group["trades"], "wins": group["wins"],
                "losses": group["losses"], "breakeven": group["breakeven"],
                "net_pnl": rounded(group["net_pnl"]),
                "win_rate": rounded(Decimal(group["wins"]) / group["trades"] * 100),
                "win_rate_basis": "wins / all trades, including breakeven",
            })
        return result

    winners = [trade for trade in strategy_trades if trade["outcome"] == "WIN"]
    losers = [trade for trade in strategy_trades if trade["outcome"] == "LOSS"]
    gross_wins = sum((trade["_net_pnl_decimal"] for trade in winners), Decimal("0"))
    gross_losses = abs(sum((trade["_net_pnl_decimal"] for trade in losers), Decimal("0")))
    net_total = sum((trade["_net_pnl_decimal"] for trade in strategy_trades), Decimal("0"))
    expectancy = net_total / len(strategy_trades) if strategy_trades else None
    profit_factor = (
        rounded(gross_wins / gross_losses, "0.001") if gross_losses
        else "INF" if gross_wins > 0 else None
    )
    strategy_output = [{key: value for key, value in trade.items() if key != "_net_pnl_decimal"}
                       for trade in strategy_trades]
    excluded_output = [{key: value for key, value in trade.items() if key != "_net_pnl_decimal"}
                       for trade in excluded_trades]
    return {
        "trade_count": len(strategy_trades), "audit_trade_count": len(enriched),
        "excluded_trade_count": len(excluded_trades),
        "invalid_pnl_trade_count": invalid_pnl_count,
        "realized_net_pnl": rounded(net_total),
        "expectancy_per_trade": rounded(expectancy) if expectancy is not None else None,
        "profit_factor": profit_factor,
        "average_win": rounded(gross_wins / len(winners)) if winners else None,
        "average_loss": rounded(-gross_losses / len(losers)) if losers else None,
        "attributed_trade_count": len(strategy_trades),
        "unattributed_trade_count": len(excluded_trades),
        "outcomes": {
            "wins": len(winners), "losses": len(losers),
            "breakeven": len(strategy_trades) - len(winners) - len(losers),
        },
        "modules": module_rows, "by_symbol": group_stats("symbol"),
        "by_direction": group_stats("side"), "by_exit_reason": group_stats("exit_reason"),
        "trades": strategy_output[-100:], "excluded_trades": excluded_output[-100:],
        "scan_decisions": decisions[-100:],
        "interpretation": (
            "Strategy metrics include only strategy-managed trades with persisted module-score "
            "evidence. Manual, legacy, and TEST/DEMO trades are excluded from strategy metrics "
            "but retained in audit history. Module win rates include breakeven samples; module "
            "averages are descriptive associations, not proof of causation."
        ),
    }


@router.get('/analytics/excursions')
def trade_excursion_analytics():
    """Return excursion metrics for the same attributed strategy cohort as Quant Analytics."""
    from collections import defaultdict
    from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

    with connect() as db:
        rows = [dict(row) for row in db.execute(
            "SELECT position_id,symbol,side,quantity,entry_price,initial_stop_loss,status,"
            "opened_at,closed_at,net_pnl,mfe_r,mae_r,realised_r,profit_given_back_r,"
            "excursion_json,strategy_managed FROM positions WHERE strategy_managed=1 ORDER BY opened_at"
        )]
        entry_events = [dict(event) for event in db.execute(
            "SELECT event_type,payload FROM journal WHERE event_type='STRATEGY_PAPER_ENTRY' ORDER BY seq"
        )]

    entry_by_id = {}
    for event in entry_events:
        try:
            payload = json.loads(event["payload"])
        except (TypeError, ValueError):
            continue
        if payload.get("position_id"):
            entry_by_id[payload["position_id"]] = payload

    def decimal_value(value):
        try:
            result = Decimal(str(value))
        except (InvalidOperation, TypeError, ValueError):
            return None
        return result if result.is_finite() else None

    def rounded(value):
        return float(value.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))

    trades = []
    bucket_totals = defaultdict(Decimal)
    completed_count = 0
    measured_completed = 0
    open_count = 0
    unmeasured_closed = 0
    for row in rows:
        entry = entry_by_id.get(row["position_id"], {})
        attribution = {
            "symbol": row["symbol"], "strategy_managed": bool(row["strategy_managed"]),
            "module_scores": entry.get("module_scores") if isinstance(entry.get("module_scores"), dict) else {},
        }
        if not is_strategy_analytics_trade(attribution):
            continue
        try:
            state = json.loads(row.get("excursion_json") or "{}")
            if not isinstance(state, dict):
                state = {}
        except (TypeError, ValueError):
            state = {}
        count_value = decimal_value(state.get("observation_count") or 0)
        observed = bool(state.get("last_excursion_at")) or (count_value is not None and count_value > 0)
        buckets = state.get("time_in_r_buckets") or {} if observed else {}
        if row["status"] == "OPEN":
            open_count += 1
        elif row["status"] == "CLOSED":
            completed_count += 1
            if observed:
                measured_completed += 1
            else:
                unmeasured_closed += 1
        for name, seconds in buckets.items():
            value = decimal_value(seconds)
            if value is not None and value > 0:
                bucket_totals[name] += value
        trade = {
            "position_id": row["position_id"], "symbol": row["symbol"], "side": row["side"],
            "status": row["status"], "opened_at": row["opened_at"], "closed_at": row["closed_at"],
            "measured": observed,
            # excursion_json is the canonical persisted observation payload;
            # numeric columns remain a compatibility fallback for older rows.
            "mfe_r": state.get("mfe_r", row.get("mfe_r")) if observed else None,
            "mae_r": state.get("mae_r", row.get("mae_r")) if observed else None,
            "realised_r": state.get("realised_r", row.get("realised_r")) if observed and row["status"] == "CLOSED" else None,
            "profit_given_back_r": state.get("profit_given_back_r", row.get("profit_given_back_r")) if observed and row["status"] == "CLOSED" else None,
            "time_in_r_buckets": buckets,
            "observation_basis": "LIVE_GUARDIAN_EXECUTABLE_BID_ASK_SAMPLES",
        }
        trades.append(trade)

    def average(field):
        values = []
        for trade in trades:
            if trade["status"] != "CLOSED" or not trade["measured"]:
                continue
            value = decimal_value(trade.get(field))
            if value is not None:
                values.append(value)
        return rounded(sum(values, Decimal("0")) / len(values)) if values else None

    return {
        "trade_count": len(trades), "closed_trade_count": completed_count,
        "open_trade_count": open_count, "measured_closed_trade_count": measured_completed,
        "unmeasured_closed_trade_count": unmeasured_closed,
        "average_mfe_r": average("mfe_r"), "average_mae_r": average("mae_r"),
        "average_realised_r": average("realised_r"),
        "average_profit_given_back_r": average("profit_given_back_r"),
        "time_in_r_buckets_seconds": {key: rounded(value) for key, value in sorted(bucket_totals.items())},
        "trades": trades[-100:],
        "measurement_note": (
            "Only attributed strategy trades with at least one persisted guardian observation "
            "contribute to excursion averages. Paper measurements use guardian-observed executable "
            "bid/ask samples; elapsed bucket time is capped at 60 seconds per sample. Missing "
            "legacy history is not reconstructed."
        ),
        "live_orders_enabled": False,
    }


@router.get('/paper/performance')
def paper_performance_summary():return paper_performance()
@router.get('/quotes')
def quotes():
 rows,quality=_quotes_or_empty()
 return {'source':quality['source'],'items':rows,'data_quality':quality}

@router.get('/quotes/socket')
def socket_quotes():
  """Serve detached quote/depth snapshots; never read or mutate socket internals here."""
  from services.quote_snapshot_store import read_quotes, read_depths, snapshot as store_snapshot
  from datetime import datetime, timezone
  symbols=list(WATCHLIST.values())+list(_DASHBOARD_INDEX_SYMBOLS)
  quote_rows=read_quotes(symbols,max_age_seconds=15)
  depth_rows=read_depths(symbols,max_age_seconds=15)
  store=store_snapshot()
  transport=_socket_diagnostics_snapshot()
  items=[]
  for symbol in symbols:
   quote=quote_rows.get(symbol)
   if not quote:
    continue
   quality=_dashboard_quote_quality(symbol,quote,now=datetime.now(timezone.utc))
   depth=depth_rows.get(symbol)
   depth_valid=bool(depth and depth.get("valid") is True
    and depth.get("source")=="FYERS_DEPTH_SOCKET"
    and isinstance(depth.get("bids"),list) and depth.get("bids")
    and isinstance(depth.get("asks"),list) and depth.get("asks"))
   l1_bid=quote.get("bid");l1_ask=quote.get("ask")
   bid=depth.get("bid") if depth_valid else l1_bid
   ask=depth.get("ask") if depth_valid else l1_ask
   bids=depth.get("bids",[]) if depth_valid else []
   asks=depth.get("asks",[]) if depth_valid else []
   try:
    bid_total=sum(max(0,int(level.get("size") or 0)) for level in bids)
    ask_total=sum(max(0,int(level.get("size") or 0)) for level in asks)
    bid_top=max(0,int(bids[0].get("size") or 0)) if bids else 0
    ask_top=max(0,int(asks[0].get("size") or 0)) if asks else 0
   except (TypeError,ValueError,OverflowError):
    depth_valid=False;bid_total=ask_total=bid_top=ask_top=0
    bid=l1_bid;ask=l1_ask;bids=[];asks=[]
   items.append({
    "symbol":display_symbol(symbol),"fyers_symbol":symbol,"ltp":quote.get("ltp"),
    "bid":bid,"ask":ask,"l1_bid":l1_bid,"l1_ask":l1_ask,
    "change":quote.get("change"),"change_pct":quote.get("change_pct"),
    "volume":quote.get("volume"),"last_trade_timestamp":quote.get("last_trade_timestamp"),
    "timestamp":quote.get("last_trade_timestamp") or quote.get("observation_timestamp"),
    "snapshot_received_at":quote.get("received_at"),
    "socket_fresh":quality.get("quote_fresh") is True,
    "socket_age_seconds":quality.get("last_trade_age_seconds"),
    "quote_fresh":quality.get("quote_fresh") is True,
    "quote_valid":quality.get("quote_valid") is True,
    "breadth_valid":quality.get("breadth_valid") is True,
    "breadth_fresh":quality.get("quote_fresh") is True,
    "entry_eligible":False,"market_data_entry_eligible":False,
    "spread_pct":quality.get("spread_pct"),
    "depth_valid":depth_valid,"depth_fresh":depth_valid,
    "depth_source":"FYERS_DEPTH_SOCKET" if depth_valid else None,
    "bid_depth_qty":bid_total,"ask_depth_qty":ask_total,
    "bid_top_qty":bid_top,"ask_top_qty":ask_top,
    "bid_levels":bids,"ask_levels":asks,
    "source":"FYERS_QUOTE_SNAPSHOT_STORE","upstream_source":"FYERS_DATA_SOCKET",
    "quality_reasons":quality.get("quality_reasons",[]),
    "entry_rejection_reasons":quality.get("entry_rejection_reasons",[]),
   })
  connected=transport.get("connected") is True and store.get("worker_alive") is True
  return {
   "status":("DEGRADED" if store.get("universe_loaded") is not True
             else "RUNNING" if connected and items
             else store.get("status","WAITING_FOR_QUOTES")),
   "source":"FYERS_QUOTE_SNAPSHOT_STORE","upstream_source":"FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT",
   "connected":connected,"transport_connected":transport.get("transport_connected"),
   "recovery_required":transport.get("recovery_required"),
   "fresh_symbols":len(items),"symbols_expected":len(symbols),
   "symbols_returned":len(items),"equity_universe_size":len(WATCHLIST),
   "equity_symbols_expected":len(WATCHLIST),"equity_symbols_returned":sum(1 for item in items if item.get("fyers_symbol") in WATCHLIST.values()),
   "index_symbols_returned":sum(1 for item in items if item.get("fyers_symbol") in _DASHBOARD_INDEX_SYMBOLS),
   "index_symbols_expected":2,"total_subscription_count":len(WATCHLIST)+2,
   "universe_complete":len(items)==len(symbols),"items":items,
   "quote_store":store,"feed_diagnostics":transport.get("feed_diagnostics",{}),
   "diagnostic_snapshot_available":transport.get("diagnostic_snapshot_available") is True,
   "entry_authorized":False,"live_orders_enabled":False,
   "reason":"Detached read-only quote/depth snapshot; never grants entry or live-order authority.",
  }

@router.get('/quotes/stream')
def socket_quote_stream():
 import json
 def events():
  # EventSource reconnects after this bounded one-snapshot response.
  yield "retry: 1000\n\n"
  try:
   max_seconds=float(_QUOTE_STREAM_MAX_SECONDS)
  except (TypeError,ValueError,OverflowError):
   max_seconds=0.0
  if not max_seconds>0:
   return
  started=time.monotonic()
  try:
   payload=socket_quotes()
   encoded=json.dumps(payload,separators=(",",":"),allow_nan=False)
  except (TypeError,ValueError,OverflowError):
   encoded=json.dumps({"status":"UNAVAILABLE","reason":"QUOTE_STREAM_SNAPSHOT_INVALID"},separators=(",",":"))
  if time.monotonic()-started<=max_seconds:
   yield "data: "+encoded+"\n\n"
 return StreamingResponse(events(),media_type="text/event-stream",headers={"Cache-Control":"no-cache, no-transform","Connection":"keep-alive","X-Accel-Buffering":"no"})

@router.get('/dashboard/gold')
def gold_dashboard_snapshot():
    """Read-only operational snapshot for the enhanced control-centre UI."""
    with connect() as db:
        position_rows=[dict(r) for r in db.execute(
            "SELECT position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,opened_at,closed_at,gross_pnl,net_pnl,exit_price,mis_leverage_factor FROM positions ORDER BY opened_at DESC LIMIT 250"
        )]
        event_rows=[dict(r) for r in db.execute(
            "SELECT seq,event_type,payload,created_at FROM journal ORDER BY seq DESC LIMIT 250"
        )]
        event_count_total=int(db.execute("SELECT COUNT(*) FROM journal").fetchone()[0])
        state_rows={r["key"]:r["value"] for r in db.execute(
            "SELECT key,value FROM app_state WHERE key IN ('kill_switch')"
        )}
    events=[]
    for row in event_rows:
        try: payload=json.loads(row.get("payload") or "{}")
        except (TypeError,ValueError): payload={"payload_unavailable":True}
        events.append({"seq":row.get("seq"),"event_type":row.get("event_type"),
            "created_at":row.get("created_at"),"symbol":payload.get("symbol"),
            "position_id":payload.get("position_id"),"scan_cycle_id":payload.get("scan_cycle_id") or payload.get("cycle_id"),
            "stage":payload.get("stage") or payload.get("failed_stage") or payload.get("completed_stage"),
            "status":payload.get("status"),"reason":payload.get("reason") or payload.get("message"),
            "payload":payload})
    from services.paper_performance import is_test_or_demo_trade
    open_rows=[p for p in position_rows if p.get("status")=="OPEN" and not is_test_or_demo_trade(p)]
    closed_rows=[p for p in position_rows if p.get("status")=="CLOSED" and not is_test_or_demo_trade(p)]
    from services.risk import daily_paper_stats,active_position_stop_risk
    from services.paper_risk_config import (DAILY_LOSS_LIMIT_PCT, MAX_PEAK_DRAWDOWN_PCT,
        GLOBAL_ACTIVE_STOP_RISK_PCT, MAX_OPEN_POSITIONS, MAX_DAILY_LOSSES,
        RISK_PER_TRADE_PCT, CASH_UTILIZATION_CAP, MIS_MAX_LEVERAGE,
        MIS_MIN_MARGIN_PCT, MAX_PARTICIPATION_PCT)
    risk_positions=positions()
    active_risk,risk_issues=active_position_stop_risk(risk_positions)
    gross_open_exposure=sum((Decimal(str(p["entry_price"]))*Decimal(str(p["quantity"]))
        for p in open_rows),Decimal("0"))
    simulated_margin_used=Decimal("0")
    for position in open_rows:
        try:
            raw_leverage=position.get("mis_leverage_factor")
            raw_leverage="1.00" if raw_leverage is None or str(raw_leverage).strip()=="" else raw_leverage
            position_leverage=Decimal(str(raw_leverage))
        except (InvalidOperation,TypeError,ValueError):
            position_leverage=Decimal("1.00")
            risk_issues.append("OPEN_POSITION_MIS_LEVERAGE_STATE_INVALID")
        if not position_leverage.is_finite() or position_leverage<1 or position_leverage>MIS_MAX_LEVERAGE:
            position_leverage=Decimal("1.00")
            risk_issues.append("OPEN_POSITION_MIS_LEVERAGE_STATE_INVALID")
        simulated_margin_used += Decimal(str(position["entry_price"]))*Decimal(str(position["quantity"]))/position_leverage
    daily=daily_paper_stats()
    daily_pnl=daily.get("realized_net_pnl",Decimal("0"))
    daily_unrealized=daily.get("session_unrealized_net_pnl",Decimal("0"))
    daily_net_pnl=Decimal(str(daily_pnl))+Decimal(str(daily_unrealized))
    risk_data_issues=list(risk_issues)
    if daily.get("peak_drawdown_pct") is None or daily.get("peak_drawdown_active") is None:
        risk_data_issues.append("PAPER_PEAK_DRAWDOWN_STATE_UNAVAILABLE")
    try:
        performance=paper_performance()
        balance=performance.get("balance")
        unrealized=Decimal(str(daily.get("unrealized_net_pnl") or "0"))
        marks_sufficient = daily.get("mark_available") is True or not open_rows
        equity=(Decimal(str(balance))+unrealized) if balance is not None and marks_sufficient else None
        if equity is not None and (not equity.is_finite() or equity<=0):
            equity=None
            risk_data_issues.append("PAPER_ACCOUNT_EQUITY_INVALID")
    except (RuntimeError,TypeError,ValueError,ArithmeticError):
        performance={}
        equity=None
        risk_data_issues.append("PAPER_CAPITAL_UNAVAILABLE")
    capital_configured=bool(performance.get("capital_configured")) and equity is not None
    simulated_margin_cap=equity*CASH_UTILIZATION_CAP if equity is not None else None
    simulated_margin_remaining=(max(Decimal("0"),simulated_margin_cap-simulated_margin_used)
        if simulated_margin_cap is not None else None)
    if not capital_configured:
        risk_data_issues.append("PAPER_STARTING_CAPITAL_NOT_CONFIGURED")
    if equity is not None:
        global_cap=equity*GLOBAL_ACTIVE_STOP_RISK_PCT/Decimal("100")
        # Match the entry risk engine: the daily loss budget is based on
        # start-of-day equity, not the current balance after today's P&L.
        day_start_equity=max(Decimal("0"),equity-daily_net_pnl)
        daily_cap=day_start_equity*DAILY_LOSS_LIMIT_PCT/Decimal("100")
        global_remaining=max(Decimal("0"),global_cap-active_risk)
        daily_remaining=max(Decimal("0"),daily_cap+daily_net_pnl)
    else:
        global_cap=daily_cap=global_remaining=daily_remaining=None
    security_master = load_instrument_tick_sizes(allow_network=False)
    security_controls = security_master.get("security_controls") or {}
    security_controls_complete = bool(security_master.get("valid")) and not security_master.get("security_controls_missing")
    surveillance_status = (
        "FYERS_DAILY_MASTER_CHECKS_ACTIVE" if security_controls_complete
        else "NOT_VERIFIED_PAPER_ONLY"
    )
    risk_snapshot={
        "equity":str(equity) if equity is not None else None,
        "capital_configured":capital_configured,
        "active_stop_risk":str(active_risk),
        "gross_open_exposure":str(gross_open_exposure),
        "simulated_margin_used":str(simulated_margin_used),
        "simulated_margin_remaining":str(simulated_margin_remaining) if simulated_margin_remaining is not None else None,
        "global_active_risk_limit":str(global_cap) if global_cap is not None else None,
        "global_risk_remaining":str(global_remaining) if global_remaining is not None else None,
        "daily_realized_pnl":str(daily_pnl),
        "daily_unrealized_net_pnl":str(daily_unrealized),
        "daily_net_pnl":str(daily_net_pnl),
        "daily_loss_limit":str(daily_cap) if daily_cap is not None else None,
        "daily_loss_remaining":str(daily_remaining) if daily_remaining is not None else None,
        "losing_trades_today":daily.get("losing_trades"),
        "peak_equity":daily.get("peak_equity"),
        "peak_drawdown_pct":daily.get("peak_drawdown_pct"),
        "peak_drawdown_limit_pct":daily.get("peak_drawdown_limit_pct",str(MAX_PEAK_DRAWDOWN_PCT)),
        "peak_drawdown_active":daily.get("peak_drawdown_active"),
        "peak_drawdown_remaining_pct":(
            str(max(Decimal("0"),MAX_PEAK_DRAWDOWN_PCT-Decimal(str(daily.get("peak_drawdown_pct") or "0"))))
            if daily.get("peak_drawdown_pct") is not None else None),
        "risk_data_status":"INSUFFICIENT_DATA" if risk_data_issues or not daily.get("journal_available") else "ESTIMATED_FROM_PAPER_LEDGER",
        "risk_data_issues":list(dict.fromkeys(risk_data_issues)),
        "policy":{"mis_product_type":"INTRADAY","mis_max_leverage":str(MIS_MAX_LEVERAGE),
            "minimum_margin_reserve_pct":str(MIS_MIN_MARGIN_PCT),
            "margin_utilization_cap_pct":str(CASH_UTILIZATION_CAP*Decimal("100")),
            "max_participation_pct":str(MAX_PARTICIPATION_PCT),
            "broker_mis_eligibility":"NOT_VERIFIED_PAPER_ONLY",
            "nse_surveillance_status":surveillance_status,
            "security_control_source":security_master.get("source") if security_master.get("valid") else None,
            "security_control_master_date":security_master.get("session_date") if security_master.get("valid") else None,
            "security_control_symbols":len(security_controls),
            "security_control_missing_symbols":security_master.get("security_controls_missing") or [],
            "risk_per_trade_pct":str(RISK_PER_TRADE_PCT),"daily_loss_limit_pct":str(DAILY_LOSS_LIMIT_PCT),
            "max_daily_losses":MAX_DAILY_LOSSES,"max_open_positions":MAX_OPEN_POSITIONS,
            "global_active_stop_risk_pct":str(GLOBAL_ACTIVE_STOP_RISK_PCT),
            "max_peak_drawdown_pct":str(MAX_PEAK_DRAWDOWN_PCT),
            "cash_utilization_cap_pct":str(CASH_UTILIZATION_CAP*Decimal("100"))},
        "note":"Risk budgets use the configured paper limits and local paper ledger; they are not broker margin or live account risk."
    }
    return {"mode":"LOCAL_DEV_ONLY / PAPER","live_orders_enabled":False,
        "kill_switch":"ON" if state_rows.get("kill_switch")=="ON" else "OFF",
        "positions":{"open":len(open_rows),"closed":len(closed_rows),"capacity":MAX_OPEN_POSITIONS},
        "risk":risk_snapshot,
        "closed_positions":list(reversed([p for p in closed_rows if not is_test_or_demo_trade(p)])),"recent_events":list(reversed(events)),
        "event_count_returned":len(events),"event_count_total":event_count_total,"event_history_truncated":event_count_total>len(events),
        "source":"LOCAL_SQLITE_LEDGER_AND_HASH_CHAIN_JOURNAL",
        "generated_at":datetime.now(timezone.utc).isoformat()}

@router.get('/startup/alignment')
def startup_alignment_status():
 from services.startup_alignment import startup_alignment_snapshot
 return startup_alignment_snapshot()

@router.get('/health')
def health():return system_health()
@router.get('/data-quality')
def data_quality():
 rows,quality=_quotes_or_empty()
 return quality
@router.get('/release-gates')
def release_gates():return {'status':'NOT_APPROVED','gates':gates()}
@router.get('/experiments')
def experiments():return list_experiments()
@router.post('/experiments')
def create_experiment(req:Experiment):
 try:return register_experiment(req.hypothesis,req.parameters,req.development_period,req.experiment_count)
 except Exception as e:raise HTTPException(400,str(e))
@router.post('/paper/positions')
def create_position(req:Trade):
 side=req.side.upper()
 if side not in {'LONG','SHORT'}:raise HTTPException(400,'side must be LONG or SHORT')
 try:
  symbol=canonical_symbol(req.symbol)
  q=next((x for x in fetch_live_quotes([symbol]) if x['fyers_symbol']==symbol),None)
  if q:q=attach_market_depth(q,fetch_live_depth(symbol))
 except (MarketDataUnavailable,ValueError) as exc:
  raise HTTPException(503,str(exc))
 if not q or not q.get('entry_eligible'):
  reasons=(q or {}).get('entry_rejection_reasons',[])
  raise HTTPException(409,{'message':'FYERS quote failed entry-quality validation. Paper entry blocked.','reasons':reasons})
 entry=q['ask'] if side=='LONG' else q['bid']
 from services.paper_performance import is_test_or_demo_trade
 current_positions=[p for p in positions() if not is_test_or_demo_trade(p)]
 from services.portfolio_observations import (current_5m_bar_observation,
     build_portfolio_liquidity_book,build_pairwise_correlation_matrix)
 active_bar=current_5m_bar_observation(symbol)
 from services.rolling_indicators import get_indicator_snapshot
 indicator=get_indicator_snapshot(symbol)
 if (not isinstance(indicator,dict)
     or indicator.get("indicator_source")!="CANDLE_STORE_COMPLETED_CANDLES"):
  raise HTTPException(409,{"message":"Manual paper entry requires a ready Candle Store rolling ATR snapshot.",
      "reason":"MANUAL_ENTRY_ROLLING_ATR_NOT_READY_FROM_CANDLE_STORE"})
 try:
  atr14=Decimal(str(indicator.get("atr14")))
  same_feed=int(indicator.get("feed_generation"))==int(active_bar.get("feed_generation"))
  same_bar=int(indicator.get("latest_5m_timestamp"))==int(active_bar.get("latest_completed_timestamp"))
 except (TypeError,ValueError,InvalidOperation,OverflowError):
  atr14=Decimal("0");same_feed=same_bar=False
 if not atr14.is_finite() or atr14<=0 or not same_feed or not same_bar:
  raise HTTPException(409,{"message":"Manual paper entry ATR is stale or not aligned with the active Candle Store generation.",
      "reason":"MANUAL_ENTRY_ROLLING_ATR_STALE_OR_MISALIGNED"})
 liquidity_book=build_portfolio_liquidity_book(current_positions,{"symbol":q["symbol"],
     "side":side,"quantity":req.quantity,"quote":q,"active_bar":active_bar})
 correlation_matrix=build_pairwise_correlation_matrix(
     [p["symbol"] for p in current_positions if p["status"]=="OPEN"]+[q["symbol"]])
 master=load_instrument_tick_sizes()
 symbol_key=display_symbol(symbol)
 if not master.get("valid") or symbol_key not in master.get("tick_sizes",{}):
  raise HTTPException(409,{'message':'A valid reviewed FYERS instrument master entry is required.','instrument_master':master})
 if (symbol_key not in (master.get("tick_sizes") or {})
         or symbol_key not in (master.get("security_controls") or {})):
  raise HTTPException(409,{"message":"The daily FYERS master does not contain verified controls for this symbol.",
      "reason":"SECURITY_CONTROL_MASTER_MISSING","symbol":symbol_key})
 tick=master["tick_sizes"][symbol_key]
 from services.security_controls import evaluate_security_control
 security_decision=evaluate_security_control(
     (master.get("security_controls") or {}).get(symbol_key),side=side,ltp=q.get("ltp"))
 if not security_decision["allowed"]:
  raise HTTPException(409,{"message":"Daily FYERS security-control gate rejected the paper entry.",
      "reason":"SECURITY_REGULATORY_CONTROL_BLOCKED","security_control":security_decision})
 observed_spread_bps=str(Decimal(str(q["spread_pct"]))*Decimal("100"))
 risk=assess_new_entry(req.quantity,str(entry),req.stop_loss,current_positions,target_price=req.target_price,
     side=side,symbol=q["symbol"],sector=SECTOR_MAP.get(q["symbol"]),
     liquidity_positions=liquidity_book,observed_spread_bps=observed_spread_bps,
     correlation_matrix=correlation_matrix,tick_size=tick,atr14=atr14)
 if not risk['approved']:raise HTTPException(409,{'message':'Risk approval rejected','risk':risk})
 if req.strategy_managed:
  raise HTTPException(400,'Strategy-managed entries must originate from the governed strategy scanner.')
 from services.entry_authority import authorize_paper_entry
 from core.spec_controls import is_tick_aligned
 authority=authorize_paper_entry(quote=q,risk_model_status="INSUFFICIENT_DATA",
     phase="PHASE_1_VALIDATION",instrument_valid=True,candles_complete=False,
     entry_kind="MANUAL",candles_required=False)
 if not authority["authorized"]:
  raise HTTPException(409,{'message':'Central paper-entry authority blocked the entry','authority':authority})
 try:
  for field,value in (("entry",entry),("stop_loss",req.stop_loss),("target_price",req.target_price)):
   if not is_tick_aligned(str(value),tick):raise ValueError(f"{field} is not aligned to tick size {tick}")
 except ValueError as exc:raise HTTPException(400,str(exc))
 session_date=authority["gates"]["exchange_session"]["session_date"]
 session_key=f"paper_entry:{session_date}:{symbol_key}"
 try:return open_position(q['symbol'],side,req.quantity,str(q['bid']),str(q['ask']),req.stop_loss,req.target_price,
     strategy_managed=False,session_key=session_key,tick_size=tick,
     quote_snapshot=q,require_market_session=True)
 except Exception as e:raise HTTPException(400,str(e))
@router.post('/paper/positions/{pid}/close')
def close_trade(pid:str):
 p=next((x for x in positions() if x['position_id']==pid and x['status']=='OPEN'),None)
 if not p:raise HTTPException(404,'Open position not found')
 try:
  from services.quote_snapshot_store import read_quotes,read_depths
  from services.market_data import canonical_symbol,fetch_live_depth,attach_market_depth,attach_quote_store_depth_snapshot,validate_executable_exit_quote
  symbol=canonical_symbol(p['symbol'])
  quote=read_quotes([symbol],max_age_seconds=15).get(symbol)
  if not quote:raise MarketDataUnavailable('Fresh Quote Snapshot Store observation unavailable.')
  depth=read_depths([symbol],max_age_seconds=15).get(symbol)
  q=attach_quote_store_depth_snapshot(quote,depth)
  if not q.get('depth_valid'):
   q=attach_market_depth(q,fetch_live_depth(symbol,force_refresh=True))
   q['quote_source']='FYERS_QUOTE_SNAPSHOT_STORE'
   q['upstream_source']='FYERS_DATA_SOCKET_READ_ONLY_SNAPSHOT'
  from services.paper_broker import _validate_quantity
  check=validate_executable_exit_quote(q,symbol=symbol,side=p['side'],quantity=_validate_quantity(p['quantity']),require_depth=True)
  if not check.get('valid'):raise MarketDataUnavailable('Executable FYERS exit book invalid: '+','.join(check.get('reasons',[])))
 except (MarketDataUnavailable,ValueError) as exc:
  raise HTTPException(503,str(exc))
 try:return close_position(pid,str(q['bid']),str(q['ask']),quote_snapshot=q)
 except Exception as e:raise HTTPException(400,str(e))
@router.post('/kill-switch')
def kill():
 with connect() as db:
  db.execute("BEGIN IMMEDIATE")
  try:
   activate(db,level="ACCOUNT_FREEZE",actor="LOCAL_OPERATOR",reason="Dashboard operator kill switch")
   db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('kill_switch','ON')")
   append_event_in_transaction(db,"OPERATOR_KILL_SWITCH",{"scope":"ACCOUNT_FREEZE","mode":"LOCAL_PAPER_APP"})
   db.execute("COMMIT")
  except Exception:
   db.execute("ROLLBACK")
   raise
 return {'kill_switch':'ON','hierarchical_level':'ACCOUNT_FREEZE','entries_authorized':False}
@router.get('/reports/trades.csv')
def csv_report():
 with connect() as db:rows=db.execute('SELECT * FROM positions ORDER BY opened_at').fetchall()
 out=io.StringIO()
 if rows:w=csv.DictWriter(out,fieldnames=rows[0].keys());w.writeheader();w.writerows([dict(x) for x in rows])
 return PlainTextResponse(out.getvalue(),media_type='text/csv',headers={'Content-Disposition':'attachment; filename=tradingpartner_trades.csv'})
@router.get('/reports/audit.json')
def audit_report():
 with connect() as db:data={k:[dict(x) for x in db.execute('SELECT * FROM '+t)] for k,t in {'positions':'positions','experiments':'experiments','journal':'journal'}.items()}
 return Response(json.dumps({'mode':'PAPER_ONLY',**data},indent=2),media_type='application/json',headers={'Content-Disposition':'attachment; filename=tradingpartner_audit.json'})


@router.get("/execution/parity")
def execution_parity_status():
    """Expose shared paper/live decision contract and fail-closed live adapter state."""
    from services.live_execution_adapter import LiveExecutionAdapter, execution_parity_contract
    adapter = LiveExecutionAdapter()
    return {
        "status": "SHARED_POLICY_WITH_LIVE_EXECUTION_DISABLED",
        "contract": execution_parity_contract(),
        "live_adapter": adapter.status(),
        "paper_mode": True,
        "live_orders_enabled": False,
    }
