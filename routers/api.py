import csv,io,json,copy,time
from decimal import Decimal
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

# Reuse the detached socket diagnostic snapshot across rapid dashboard refreshes.
# This reduces how often dashboard requests acquire the live socket-state lock;
# it does not change socket, tick, lock, or candle-builder behavior.
_DATA_FEED_SOCKET_SNAPSHOT_LOCK=threading.Lock()
_DATA_FEED_SOCKET_SNAPSHOT_CACHE=None
_DATA_FEED_SOCKET_SNAPSHOT_AT=0.0
_DATA_FEED_SOCKET_SNAPSHOT_TTL_SECONDS=5.0

def _cached_data_feed_socket_snapshot(snapshot_fn):
 global _DATA_FEED_SOCKET_SNAPSHOT_CACHE,_DATA_FEED_SOCKET_SNAPSHOT_AT
 now=time.monotonic()
 with _DATA_FEED_SOCKET_SNAPSHOT_LOCK:
  if (_DATA_FEED_SOCKET_SNAPSHOT_CACHE is not None
      and now-_DATA_FEED_SOCKET_SNAPSHOT_AT < _DATA_FEED_SOCKET_SNAPSHOT_TTL_SECONDS):
   return copy.deepcopy(_DATA_FEED_SOCKET_SNAPSHOT_CACHE)
  fresh=snapshot_fn()
  _DATA_FEED_SOCKET_SNAPSHOT_CACHE=copy.deepcopy(fresh)
  _DATA_FEED_SOCKET_SNAPSHOT_AT=time.monotonic()
  return fresh

# A fresh check observes post-start WebSocket quotes without restarting the socket.
_DATA_FEED_CHECK_LOCK=threading.Lock()
_DATA_FEED_CHECK=None
_DATA_FEED_CHECK_TIMEOUT_SECONDS=60.0
def _estimate_position_exit_costs(entry, mark, quantity, side):
 """Use the ledger's published NSE intraday charge model for monitor estimates."""
 from services.trading_costs import calculate_equity_intraday_charges
 return Decimal(calculate_equity_intraday_charges(
  entry_price=entry, exit_price=mark, quantity=quantity, side=side
 )["total_charges"])


class Trade(BaseModel):
 symbol:str=Field(min_length=1,max_length=40);side:str;quantity:int=Field(ge=1,le=1000);stop_loss:str;target_price:str;strategy_managed:bool=False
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

def _socket_dashboard_quote_snapshot():
 """Build dashboard display rows from the already-subscribed socket without REST calls."""
 payload=socket_quotes()
 rows=[]
 for item in payload.get("items",[]):
  checked=validate_quote(
   bid=item.get("bid"),ask=item.get("ask"),ltp=item.get("ltp"),
   volume=item.get("volume"),timestamp=item.get("last_trade_timestamp"),
   received_at=item.get("received_at")
  )
  ltp=item.get("ltp")
  try:positive_ltp=float(ltp)>0
  except (TypeError,ValueError,OverflowError):positive_ltp=False
  socket_fresh=bool(item.get("socket_fresh") and positive_ltp)
  reasons=list(checked.get("entry_rejection_reasons") or [])
  reasons.append("SCANNER_PRIORITY_SOCKET_DISPLAY_ONLY")
  depth_valid=bool(item.get("depth_valid"))
  rows.append({
   "symbol":item.get("symbol"),"fyers_symbol":item.get("fyers_symbol"),
   "bid":item.get("bid"),"ask":item.get("ask"),"ltp":ltp,
   "spread_pct":checked.get("spread_pct"),"volume":item.get("volume") or 0,
   "change":item.get("change"),"change_pct":item.get("change_pct"),
   "open":item.get("open"),"high":item.get("high"),"low":item.get("low"),
   "previous_close":item.get("previous_close"),
   "timestamp":item.get("last_trade_timestamp"),
   "last_trade_timestamp":item.get("last_trade_timestamp"),
   "last_trade_age_seconds":checked.get("last_trade_age_seconds"),
   # Socket receipt age is the live-quote freshness signal. FYERS SymbolUpdate
   # does not always carry a usable exchange last-trade timestamp, so do not
   # incorrectly mark a recent positive-price socket update as stale.
   "quote_age_seconds":item.get("socket_age_seconds"),
   "snapshot_received_at":item.get("received_at"),
   "snapshot_age_seconds":item.get("socket_age_seconds"),
   "quote_fresh":socket_fresh,"socket_live":socket_fresh,
   "quote_freshness_basis":"FYERS_SOCKET_RECEIPT_AGE_15S",
   "quote_valid":checked.get("quote_valid"),
   "breadth_valid":socket_fresh,"breadth_fresh":socket_fresh,
   "depth_status":"VALID" if depth_valid and item.get("depth_fresh") else "STALE" if depth_valid else "NOT_CHECKED",
   "depth_valid":depth_valid,"depth_fresh":bool(item.get("depth_fresh")),
   "entry_eligible":False,"market_data_entry_eligible":False,
   "entry_rejection_reasons":list(dict.fromkeys(reasons)),
   "quality_reasons":checked.get("quality_reasons") or [],
   "source":"FYERS_DATA_SOCKET",
  })
 quality=quality_report(rows)
 quality.update({
  "display_mode":"FYERS_WEBSOCKET_DURING_SCANNER_PRIORITY",
  "entry_authorized":False,
  "reason":"Scanner has priority for shared FYERS REST capacity. Dashboard rows use existing socket observations; no REST request or entry authorization is performed."
 })
 return rows,quality

def _socket_market_index_snapshot():
 """Expose already-subscribed NIFTY and India VIX ticks for dashboard context."""
 import time
 from services.fyers_data_socket import quote_snapshot, snapshot as socket_snapshot

 stream = socket_snapshot()
 connected = bool(stream.get("connected") and not stream.get("recovery_required"))
 now = time.time()
 instruments = (
  ("NIFTY 50", "NSE:NIFTY50-INDEX"),
  ("INDIA VIX", "NSE:INDIAVIX-INDEX"),
 )
 rows = []
 for label, symbol in instruments:
  quote = quote_snapshot(symbol, max_age_seconds=86400.0) if connected else None
  if not quote:
   rows.append({
    "symbol": label, "fyers_symbol": symbol, "ltp": None,
    "change": None, "change_pct": None, "quote_fresh": False,
    "socket_live": False, "source": "FYERS_DATA_SOCKET",
   })
   continue
  received_at = float(quote.get("received_at") or now)
  age = max(0.0, now - received_at)
  rows.append({
   "symbol": label, "fyers_symbol": symbol,
   "ltp": quote.get("ltp"), "change": quote.get("change"),
   "change_pct": quote.get("change_pct"),
   "received_at": received_at, "quote_age_seconds": round(age, 2),
   "quote_fresh": bool(age <= 15.0 and float(quote.get("ltp") or 0) > 0),
   "socket_live": bool(age <= 15.0 and float(quote.get("ltp") or 0) > 0),
   "source": "FYERS_DATA_SOCKET",
  })
 return rows

def _dashboard_quote_snapshot():
 """Return informational quote rows; rotating L2 checks run independently."""
 if _scanner_priority_active():
  return _socket_dashboard_quote_snapshot()
 try:
  rows=fetch_live_quotes()
  for row in rows:
   row["depth_status"]="NOT_CHECKED"
   row["depth_valid"]=False
   row["depth_fresh"]=False
   row["market_data_entry_eligible"]=False
   row["entry_eligible"]=False
   row["entry_rejection_reasons"]=list(dict.fromkeys(
    list(row.get("entry_rejection_reasons",[]))+["FYERS_DEPTH_NOT_CHECKED_ON_DASHBOARD"]
   ))
  quality=quality_report(rows)
  quality.update({
   "display_mode":"FYERS_QUOTES_PLUS_ROTATING_DEPTH",
   "depth_checked_symbols":0,
   "depth_valid_symbols":0,
   "depth_stale_symbols":0,
   "depth_unavailable_symbols":0,
   "depth_pending_symbols":len(rows),
   "depth_batch_size":1,
   "depth_checked_in_this_refresh":[],
   "entry_authorized":False,
   "reason":"FYERS Quotes snapshot plus independent rotating genuine L2 checks. Unchecked symbols remain unverified; dashboard never grants entry authorization."
  })
  return rows,quality
 except (MarketDataUnavailable,ValueError) as exc:
  return [],quality_report([])|{"display_mode":"FYERS_QUOTES_PLUS_ROTATING_DEPTH","depth_checked_symbols":0,"depth_valid_symbols":0,"depth_stale_symbols":0,"depth_unavailable_symbols":0,"depth_pending_symbols":0,"entry_authorized":False,"reason":str(exc)}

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
 """Check one watchlist book per call; never grants entry authorization."""
 import time
 from services.fyers_data_socket import quote_snapshot
 if _scanner_priority_active():
  return {"status":"THROTTLED","retry_after_seconds":10,
          "reason":"SCANNER_REST_PRIORITY","entry_authorized":False,"item":None}
 symbol,retry_after=_next_dashboard_depth_symbol()
 if symbol is None:
  return {"status":"THROTTLED","retry_after_seconds":retry_after,
          "entry_authorized":False,"item":None}
 try:
  depth=fetch_live_depth(symbol)
  tick=quote_snapshot(symbol)
  if tick:
   quote={
    "symbol":display_symbol(symbol),"fyers_symbol":symbol,
    "bid":tick.get("bid"),"ask":tick.get("ask"),"ltp":tick.get("ltp"),
    "volume":tick.get("volume"),"timestamp":tick.get("last_trade_timestamp"),
    "last_trade_timestamp":tick.get("last_trade_timestamp"),
    "snapshot_received_at":tick.get("received_at"),
    "response_received_at":tick.get("received_at"),
    "source":"FYERS_DATA_SOCKET"
   }
   item=attach_market_depth(quote,depth)
  else:
   bid=float(depth["bid"]);ask=float(depth["ask"])
   item={
    "symbol":display_symbol(symbol),"fyers_symbol":symbol,
    "bid":bid,"ask":ask,"ltp":depth.get("ltp"),
    "volume":depth.get("volume"),
    "spread_pct":round((ask-bid)/((ask+bid)/2)*100,4) if ask>bid else None,
    "last_trade_timestamp":depth.get("last_trade_timestamp"),
    "last_trade_age_seconds":depth.get("last_trade_age_seconds"),
    "depth_source":"FYERS_DEPTH","source":"FYERS_DEPTH",
    "depth_valid":True,"depth_fresh":bool(depth.get("last_trade_fresh")),
    "quote_valid":False,"quote_fresh":False,
    "entry_rejection_reasons":["FRESH_SOCKET_QUOTE_UNAVAILABLE"],
   }
  item.update({
   "depth_status":"VALID" if item.get("depth_valid") and item.get("depth_fresh") else "STALE",
   "depth_error":None,
   "entry_eligible":False,"market_data_entry_eligible":False,
   "entry_rejection_reasons":list(dict.fromkeys(
    list(item.get("entry_rejection_reasons",[]))+["DASHBOARD_ENTRY_AUTHORIZATION_NOT_GRANTED"]
   )),
   "depth_checked_at":datetime.now(timezone.utc).isoformat(),
  })
  return {"status":"CHECKED","item":item,"next_check_seconds":_DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS,
          "entry_authorized":False}
 except (MarketDataUnavailable,ValueError,KeyError,TypeError) as exc:
  return {"status":"UNAVAILABLE","item":{
   "symbol":display_symbol(symbol),"fyers_symbol":symbol,
   "depth_status":"UNAVAILABLE","depth_valid":False,"depth_fresh":False,
   "depth_error":str(exc),"entry_eligible":False,
   "entry_rejection_reasons":["FYERS_DEPTH_VALIDATION_FAILED"],
  },"next_check_seconds":_DASHBOARD_DEPTH_MIN_INTERVAL_SECONDS,
   "entry_authorized":False}

def _nse_feed_session(now_epoch):
 """Return NSE session context without invoking the NTP entry gate."""
 try:
  from services.market_session import market_session_status
  moment=datetime.fromtimestamp(float(now_epoch),timezone.utc)
  session=market_session_status(moment,clock_report={"status":"NOT_CHECKED"})
  closed={"CLOSED_WEEKEND","CLOSED_EXCHANGE_HOLIDAY","CLOSED_PRE_SESSION","PRE_OPEN","CLOSED_POST_SESSION"}
  return {"status":session.get("status","UNKNOWN"),"market_open":session.get("market_open") is True,
          "is_closed":session.get("status") in closed,"reason":session.get("reason") or "NSE session status unavailable.",
          "session_date":session.get("session_date"),"calendar_verified":bool(session.get("calendar_verified"))}
 except Exception as exc:
  return {"status":"UNKNOWN","market_open":False,"is_closed":False,
          "reason":"NSE session status could not be verified: "+type(exc).__name__,
          "session_date":None,"calendar_verified":False}


def _candle_quality_coverage(symbol_rows, expected_symbols, scanner_audit=None):
 """Report independent candle presence, price, provenance and freshness dimensions."""
 thresholds = {"1m": 120.0, "5m": 360.0, "15m": 1200.0}
 result = {}
 for timeframe, max_age in thresholds.items():
  available, price_valid, source_valid, recent, continuous = [], [], [], [], []
  missing_reasons, quality_reasons = {}, {}
  audit = scanner_audit if isinstance(scanner_audit, dict) else {}
  if timeframe == "1m":
   feed_valid_symbols = set(audit.get("symbols_with_live_local_1m_candle_records") or [])
   feed_required_count = len(expected_symbols)
  elif timeframe == "5m":
   feed_valid_symbols = set(audit.get("symbols_with_valid_local_5m") or [])
   feed_required_count = len(expected_symbols)
  else:
   feed_valid_symbols = set(audit.get("symbols_with_valid_local_15m") or [])
   feed_required_count = int(audit.get("required_15m_symbols_count") or len(expected_symbols))
  for symbol in expected_symbols:
   item = symbol_rows.get(symbol) or {}
   frame = (item.get("candles") or {}).get(timeframe) or {}
   if int(frame.get("completed_candles") or 0) > 0:
    available.append(symbol)
   quality = frame.get("latest_quality") or {}
   age = frame.get("latest_completed_age_seconds")
   has_price = quality.get("price_quality") == "VALID"
   has_source = quality.get("coverage_status") == "COMPLETE" and quality.get("source_provenance") == "OBSERVED"
   if has_price: price_valid.append(symbol)
   if has_source: source_valid.append(symbol)
   is_fresh = quality.get("freshness") == "FRESH" and isinstance(age, (int, float)) and not isinstance(age, bool) and 0 <= age <= max_age
   if has_price and has_source and is_fresh: recent.append(symbol)
   if timeframe == "1m":
    continuity = item.get("local_1m_session_continuity") or {}
    completed = int(continuity.get("completed_minutes") or frame.get("completed_candles") or 0)
    is_continuous = has_price and has_source and is_fresh
    reason = "NO_OBSERVED_1M_CANDLES" if completed == 0 else "LATEST_1M_CANDLE_NOT_SOURCE_VALID" if not is_continuous else "RECENT_1M_CANDLE_SOURCE_VALID_GAPS_DIAGNOSTIC_ONLY"
   else:
    diagnostic = frame.get("construction_diagnostic") or {}
    is_continuous = has_price and has_source
    reason = diagnostic.get("reason") or (quality.get("reasons") or [None])[0] or ("SOURCE_CHAIN_VALID" if is_continuous else "SOURCE_CHAIN_NOT_VERIFIED")
   if is_continuous: continuous.append(symbol)
   else: missing_reasons[symbol] = str(reason)
   if not (has_price and has_source and is_fresh):
    quality_reasons[symbol] = {
     "price": quality.get("price_quality") or "UNKNOWN",
     "source": quality.get("source_provenance") or "UNKNOWN",
     "coverage": quality.get("coverage_status") or "UNKNOWN",
     "freshness": quality.get("freshness") or "UNKNOWN",
     "age_seconds": age,
     "reasons": list(quality.get("reasons") or []),
     "construction_reason": (frame.get("construction_diagnostic") or {}).get("reason"),
    }
  result[timeframe] = {
   "symbols_with_any_completed_candle": len(available),
   "symbols_with_price_valid_candle": len(price_valid),
   "symbols_with_source_valid_candle": len(source_valid),
   "symbols_with_recent_valid_candle": len(recent),
   "symbols_with_continuous_source": len(continuous),
   "symbols_with_feed_valid_candle": len(feed_valid_symbols),
   "feed_valid_required_symbols": feed_required_count,
   "symbols_missing_feed_valid_candle": [s for s in expected_symbols if (timeframe != "15m" or s != "NSE:INDIAVIX-INDEX") and s not in feed_valid_symbols],
   "symbols_missing_recent_valid_candle": [s for s in expected_symbols if s not in recent],
   "symbols_missing_continuous_source": [s for s in expected_symbols if s not in continuous],
   "symbols_missing_continuous_source_reasons": missing_reasons,
   "symbols_with_quality_exceptions": quality_reasons,
   "symbols_with_any_completed_candle_list": available,
   "window_max_age_seconds": max_age,
   "continuity_definition": "Price validity, source provenance and freshness are independent. Missing clock minutes remain diagnostics and do not invalidate an otherwise valid latest 1m candle." if timeframe == "1m" else "Price validity, complete observed source provenance and freshness are reported independently; source-chain diagnostics explain missing derived bars.",
  }
 return result

def _build_data_feed_quality(socket_state, *, now_epoch=None, expected_symbols=None):
 """Report transport, quote and scanner-ready feed health from socket cache only."""
 import time
 from monitoring.market_data_audit import audit_socket_feed
 from services.market_data import WATCHLIST

 now = time.time() if now_epoch is None else float(now_epoch)
 market_session = _nse_feed_session(now)
 market_closed = market_session.get("is_closed") is True
 symbols = socket_state.get("symbol_health") or {}
 expected = int(socket_state.get("symbols_expected") or len(symbols) or 0)
 scanner_symbols = list(expected_symbols) if expected_symbols is not None else (
  list(WATCHLIST.values()) + ["NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"]
 )
 # India VIX is deliberately 5m-only; all other scanner instruments
 # require a completed 15m candle once the first 15m interval has closed.
 required_15m_symbols = [s for s in scanner_symbols if s != "NSE:INDIAVIX-INDEX"]
 required_trade_symbols = [s for s in scanner_symbols if not s.endswith("-INDEX")]
 candle_build_progress = socket_state.get("candle_build_progress") or {}
 validation_progress = candle_build_progress.get("validation") or {}
 initial_candle_pass_complete = (
  candle_build_progress.get("initial_pass_complete") is True
  and validation_progress.get("status") == "COMPLETE"
 )
 # Global feed health is evaluated immediately from the four transport checks.
 # Candle coverage continues to populate diagnostics and candidate-level gates.
 scanner_audit = audit_socket_feed(
  socket_state, expected_symbols=scanner_symbols, now_epoch=now,
  required_15m_symbols=required_15m_symbols,
  required_trade_symbols=required_trade_symbols,
 )
 try:
  from services.fyers_history import session_prefix_diagnostics
  prefix_rows = session_prefix_diagnostics(market_session.get("session_date"))
 except Exception:
  prefix_rows = []
 prefix_by_symbol = {row.get("symbol"): row for row in prefix_rows if row.get("resolution") == "5"}
 prefix_missing = [symbol for symbol in required_trade_symbols
                   if (prefix_by_symbol.get(symbol) or {}).get("status") != "VALID"]
 if not required_trade_symbols:
  prefix_status = "NOT_REQUIRED"
 elif not prefix_rows:
  prefix_status = "NOT_OBSERVED"
 elif not prefix_missing:
  prefix_status = "VALID"
 else:
  prefix_status = "INCOMPLETE"
 fresh_quotes = sum(1 for row in symbols.values() if row.get("quote_fresh") is True)
 fresh_trades = sum(1 for row in symbols.values() if row.get("last_trade_fresh") is True)
 equity_trade_symbols = [s for s in scanner_symbols if not s.endswith("-INDEX")]
 index_symbols = [s for s in scanner_symbols if s.endswith("-INDEX")]
 equity_fresh_trades = sum(1 for s in equity_trade_symbols
                           if (symbols.get(s) or {}).get("last_trade_fresh") is True)
 index_fresh_trades = sum(1 for s in index_symbols
                          if (symbols.get(s) or {}).get("last_trade_fresh") is True)
 connected = bool(socket_state.get("connected"))
 recovery = bool(socket_state.get("recovery_required"))
 last_message = socket_state.get("last_message_at")
 try:
  if isinstance(last_message, (int, float)) and not isinstance(last_message, bool):
   last_message_epoch = float(last_message)
  elif isinstance(last_message, str) and last_message.strip():
   last_message_epoch = datetime.fromisoformat(last_message.replace("Z", "+00:00")).timestamp()
  else:
   last_message_epoch = None
  last_message_age = round(max(0.0, now - last_message_epoch), 1) if last_message_epoch is not None else None
 except (TypeError, ValueError, OverflowError):
  last_message_age = None

 # Live-feed health is independent of trade activity and historical bootstrap
 # candles. A quiet instrument is not a failed WebSocket connection.
 stale_live_quotes = list(scanner_audit.get("stale_or_missing_quotes") or [])
 message_fresh = last_message_age is not None and last_message_age <= 15.0  # diagnostic only
 live_issues = []
 if not scanner_symbols:
  live_issues.append("no expected symbols configured")
 if market_closed:
  status = "MARKET_CLOSED"
  live_issues.append("NSE regular session is closed; live quote freshness is inactive by design")
 elif not connected:
  status = "DISCONNECTED"
  live_issues.append("FYERS WebSocket is disconnected")
 elif recovery or scanner_audit.get("reconnect_gap_detected"):
  status = "DEGRADED"
  live_issues.append("WebSocket recovery/reconnect gap is unresolved")
 else:
  if scanner_audit.get("quote_stream_status") != "VALID":
   live_issues.append(
    f"quote stream stale beyond tolerance: {len(stale_live_quotes)} of {len(scanner_symbols)} symbols"
   )
  if scanner_audit.get("queue_status") != "VALID":
   live_issues.append("message queue overflow or unhealthy backlog")
  status = "DEGRADED" if live_issues else "HEALTHY"
 reason = (market_session.get("reason") if market_closed else
           ("Live FYERS stream is healthy: WebSocket, recovery, quote-stream tolerance and message queue pass. "
            "Trade activity and candle coverage are reported separately."
            if status == "HEALTHY" else "Live feed check failed: " + "; ".join(live_issues) + "."))

 scanner_issues = []
 if scanner_audit.get("stale_or_missing_quotes"):
  scanner_issues.append(f"{len(scanner_audit['stale_or_missing_quotes'])} stale/missing quotes")
 if scanner_audit.get("stale_or_missing_last_trades"):
  scanner_issues.append(f"{len(scanner_audit['stale_or_missing_last_trades'])} symbols without a fresh last trade")
 if scanner_audit.get("symbols_missing_1m"):
  scanner_issues.append(str(len(scanner_audit["symbols_missing_1m"])) + " symbols missing completed live 1m candles")
 if scanner_audit.get("symbols_missing_5m"):
  scanner_issues.append(
   f"{len(scanner_audit['symbols_missing_5m'])} symbols have no scanner-valid recent 5m candle"
  )
 if scanner_audit.get("symbols_missing_15m"):
  scanner_issues.append(
   f"{len(scanner_audit['symbols_missing_15m'])} symbols have no scanner-valid recent 15m candle"
  )
 missing_5m_reason_counts = {}
 for reasons in (scanner_audit.get("symbols_missing_5m_reasons") or {}).values():
  for reason_code in set(reasons or []):
   missing_5m_reason_counts[reason_code] = missing_5m_reason_counts.get(reason_code, 0) + 1
 if missing_5m_reason_counts:
  top_reasons = sorted(missing_5m_reason_counts.items(), key=lambda item: (-item[1], item[0]))[:4]
  scanner_issues.append("5m causes: " + ", ".join(f"{code} ({count})" for code, count in top_reasons))
 live_status = status
 scanner_status = "MARKET_CLOSED" if market_closed else scanner_audit.get("status", "DEGRADED")
 scanner_reason = (market_session.get("reason") if market_closed else
                   ("Global feed checks pass. Per-symbol candle and trade gaps remain candidate-level diagnostics."
                    if scanner_audit.get("status") == "VALID"
                    else "Global feed checks are not valid: " + (", ".join(scanner_issues) or "transport/recovery validation failed") + "."))
 # Initial universe-wide candle-construction progress is diagnostic only.
 # Per-symbol prepared-data readiness is evaluated by the shared preparation
 # service in data_feed_quality(); one missing symbol never blocks clean peers.
 candle_construction_ready = candle_build_progress.get("initial_15m_construction_complete") is True
 fifteen_minute_symbols_missing = list(candle_build_progress.get("initial_15m_symbols_missing") or [])
 candle_construction_reason = (
  "Initial sequential 15m construction pass completed."
  if candle_construction_ready else
  "Initial sequential 15m construction is still in progress; per-symbol readiness is evaluated independently."
 )
 rows = []
 for symbol, item in sorted(symbols.items()):
  frames = item.get("candles") or {}
  rows.append({
   "symbol": symbol,
   "quote_seen": bool(item.get("quote_seen")),
   "quote_age_seconds": item.get("quote_age_seconds"),
   "quote_fresh": bool(item.get("quote_fresh")),
   "last_trade_age_seconds": item.get("last_trade_age_seconds"),
   "last_trade_fresh": bool(item.get("last_trade_fresh")),
   "candle_trace": dict(item.get("candle_trace") or {}),
   "local_1m_session_continuity": dict(item.get("local_1m_session_continuity") or {}),
   "candles": {
    interval: {
     "candles": int((frames.get(interval) or {}).get("candles") or 0),
     "completed_candles": int((frames.get(interval) or {}).get("completed_candles") or 0),
     "latest_quality": dict((frames.get(interval) or {}).get("latest_quality") or {}),
     "in_progress_candles": int((frames.get(interval) or {}).get("in_progress_candles") or 0),
     "latest_observed_timestamp": (frames.get(interval) or {}).get("latest_observed_timestamp"),
     "latest_observed_age_seconds": (frames.get(interval) or {}).get("latest_observed_age_seconds"),
     "latest_completed_timestamp": (frames.get(interval) or {}).get("latest_completed_timestamp"),
     "latest_completed_age_seconds": (frames.get(interval) or {}).get("latest_completed_age_seconds"),
     "all_constituents_socket_observed": bool((frames.get(interval) or {}).get("all_constituents_socket_observed")),
     "socket_observed_constituent_count": (frames.get(interval) or {}).get("socket_observed_constituent_count"),
     "history_constituent_count": (frames.get(interval) or {}).get("history_constituent_count"),
     "timestamp_source": (frames.get(interval) or {}).get("latest_timestamp_source"),
     "history_bootstrap": dict((frames.get(interval) or {}).get("history_bootstrap") or {}),
     "history_derived_from_5m": dict((frames.get(interval) or {}).get("history_derived_from_5m") or {}),
     "construction_diagnostic": dict((frames.get(interval) or {}).get("construction_diagnostic") or {}),
    }
    for interval in ("1m", "5m", "15m")
   },
  })
 candle_quality_coverage = _candle_quality_coverage(symbols, scanner_symbols, scanner_audit)
 return {
  "status": status,
  "reason": reason,
  "transport_status": socket_state.get("status") or "UNKNOWN",
  "transport_connected": connected,
  "connected": connected,
  "recovery_required": bool(socket_state.get("recovery_required")),
  "reconnect_gap_detected": bool(socket_state.get("reconnect_gap_detected")),
  "live_feed_status": live_status,
  "live_feed_audit": {
   "status": live_status,
   "connected": connected,
   "recovery_required": recovery,
   "last_message_age_seconds": last_message_age,
   "last_message_fresh": message_fresh,
   "stale_or_missing_quotes": stale_live_quotes,
   "quote_stream_status": scanner_audit.get("quote_stream_status", "DEGRADED"),
   "stale_quote_limit": scanner_audit.get("stale_quote_limit", 0),
   "queue_status": scanner_audit.get("queue_status", "DEGRADED"),
   "queue_pending": scanner_audit.get("queue_pending"),
   "entry_authorized": False,
  },
  "market_session": market_session,
  "scanner_feed_status": scanner_status,
  "scanner_feed_reason": scanner_reason,
  "candle_construction_gate": {
   "status": "VALID" if candle_construction_ready else "WAITING_FOR_15M_CONSTRUCTION",
   "required_timeframe": "15m",
   "initial_pass_complete": candle_build_progress.get("initial_pass_complete") is True,
   "initial_15m_construction_complete": candle_construction_ready,
   "initial_15m_construction_completed_at": candle_build_progress.get("initial_15m_construction_completed_at"),
   "initial_pass_completed_at": candle_build_progress.get("initial_pass_completed_at"),
   "symbols_total": int(candle_build_progress.get("symbols_total") or len(scanner_symbols)),
   "symbols_checked_15m": int((candle_build_progress.get("timeframe_symbols_checked") or {}).get("15m") or 0),
   "symbols_missing_usable_15m": fifteen_minute_symbols_missing,
   "validation_status": validation_progress.get("status") or "PENDING",
   "reason": candle_construction_reason,
  },
  "scanner_feed_audit": scanner_audit,
  "feed_diagnostics": {
   "market_session": market_session,
   "transport": {"status":socket_state.get("status") or "UNKNOWN","connected":connected,
    "recovery_required":bool(socket_state.get("recovery_required")),
    "reconnect_gap_detected":bool(socket_state.get("reconnect_gap_detected")),
    "last_error":socket_state.get("last_error"),"last_message_age_seconds":last_message_age,
    "message_fresh":message_fresh},
   "socket": {
    **(socket_state.get("socket_diagnostics") or {}),
    "message_types":(socket_state.get("candle_diagnostics") or {}).get("messages_by_type",{}),
    "depth_messages_received":int(socket_state.get("depth_messages_received") or 0),
    "accepted_ticks":int((socket_state.get("candle_diagnostics") or {}).get("accepted_ticks") or 0),
    "rejected_ticks":int((socket_state.get("candle_diagnostics") or {}).get("rejected_ticks") or 0),
    "rejections_by_reason":(socket_state.get("candle_diagnostics") or {}).get("rejections_by_reason",{}),
    "per_symbol":[
     {"symbol":symbol,
      "quote_age_seconds":(symbols.get(symbol) or {}).get("quote_age_seconds"),
      "last_event_age_seconds":(symbols.get(symbol) or {}).get("last_event_age_seconds"),
      "depth_age_seconds":(symbols.get(symbol) or {}).get("depth_age_seconds"),
      "depth_fresh":bool((symbols.get(symbol) or {}).get("depth_fresh")),
      "depth_valid":bool((symbols.get(symbol) or {}).get("depth_valid")),
      "timestamp_source":(symbols.get(symbol) or {}).get("timestamp_source"),
      "exchange_feed_time":(symbols.get(symbol) or {}).get("exchange_feed_time"),
      "subscription_call_status":(symbols.get(symbol) or {}).get("subscription_call_status","NOT_REQUESTED"),
      "subscription_call_method":(symbols.get(symbol) or {}).get("subscription_call_method"),
      "subscription_call_error_type":(symbols.get(symbol) or {}).get("subscription_call_error_type"),
      "raw_callback_count":int((symbols.get(symbol) or {}).get("raw_callback_count") or 0),
      "last_raw_callback_at":(symbols.get(symbol) or {}).get("last_raw_callback_at"),
      "last_raw_callback_message_type":(symbols.get(symbol) or {}).get("last_raw_callback_message_type"),
      "last_message_type":((symbols.get(symbol) or {}).get("candle_trace") or {}).get("last_message_type"),
      "last_event":((symbols.get(symbol) or {}).get("candle_trace") or {}).get("last_event"),
      "last_reason":((symbols.get(symbol) or {}).get("candle_trace") or {}).get("last_reason"),
      "accepted_ticks":int(((symbols.get(symbol) or {}).get("candle_trace") or {}).get("accepted_ticks") or 0),
      "rejected_ticks":int(((symbols.get(symbol) or {}).get("candle_trace") or {}).get("rejected_ticks") or 0),
      "candle_pipeline":(symbols.get(symbol) or {}).get("candle_pipeline") or {},
      "local_1m_session_continuity":(symbols.get(symbol) or {}).get("local_1m_session_continuity") or {},
      }
     for symbol in scanner_symbols
    ],
   },
   "message_queue": dict(socket_state.get("message_queue_diagnostics") or {}),
   "live_quotes": {"expected":len(scanner_symbols),"fresh":len(scanner_symbols)-len(stale_live_quotes),
    "stale_or_missing_symbols":stale_live_quotes,"max_age_seconds":15.0},
   "last_trades": {"required":len(required_trade_symbols),
    "fresh":len(required_trade_symbols)-len(scanner_audit.get("stale_or_missing_last_trades") or []),
    "stale_or_missing_symbols":scanner_audit.get("stale_or_missing_last_trades") or [],
    "max_age_seconds":15.0},
   "candles": {
    "expected_symbols": scanner_audit.get("expected_symbols", len(scanner_symbols)),
    "required_1m_symbols_count": scanner_audit.get("required_1m_symbols_count", len(scanner_symbols)),
    "missing_1m_symbols": scanner_audit.get("symbols_missing_1m") or [],
    "symbols_with_live_local_1m_candle_records": scanner_audit.get("symbols_with_live_local_1m_candle_records") or [],
    "symbols_1m_not_yet_due": scanner_audit.get("symbols_1m_not_yet_due") or [],
    "required_15m_symbols_count": scanner_audit.get("required_15m_symbols_count", len(required_15m_symbols)),
    "missing_5m_symbols": scanner_audit.get("symbols_missing_5m") or [],
    "missing_5m_reasons": scanner_audit.get("symbols_missing_5m_reasons") or {},
    "missing_15m_reasons": scanner_audit.get("symbols_missing_15m_reasons") or {},
    "per_symbol_candle_diagnostics": scanner_audit.get("per_symbol_candle_diagnostics") or [],
    "symbols_with_local_5m_candle_records": scanner_audit.get("symbols_with_local_5m_candle_records") or [],
    "symbols_with_valid_local_5m": scanner_audit.get("symbols_with_valid_local_5m") or [],
    "missing_15m_symbols": scanner_audit.get("symbols_missing_15m") or [],
    "symbols_with_local_15m_candle_records": scanner_audit.get("symbols_with_local_15m_candle_records") or [],
    "symbols_with_live_local_15m_candle_records": scanner_audit.get("symbols_with_live_local_15m_candle_records") or [],
    "symbols_with_valid_local_15m": scanner_audit.get("symbols_with_valid_local_15m") or [],
    "symbols_15m_not_yet_due": scanner_audit.get("symbols_15m_not_yet_due") or [],
    "max_5m_age_seconds":360.0,"max_15m_age_seconds":1200.0
   },
   "strategy_session_prefix": {
    "status":prefix_status,
    "expected_symbols":len(required_trade_symbols),
    "checked_symbols":len(prefix_by_symbol),
    "valid_symbols":len(required_trade_symbols)-len(prefix_missing),
    "missing_or_incomplete_symbols":prefix_missing,
    "per_symbol":prefix_rows,
    "note":"Read-only snapshot of the strategy history adapter's existing 09:15 session-prefix validation. No REST requests are made by this dashboard diagnostic; missing intervals are never synthesized."
   },
   "entry_authorized":False,"live_orders_enabled":False
  },
  "equity_universe_size": len(WATCHLIST),
   "equity_universe_name": "NIFTY 50",
   "stock_universe": {"configured_equities": len(WATCHLIST), "available_equities": len(_AVAILABLE_WATCHLIST),
    "equity_symbols": list(WATCHLIST.keys()), "index_symbols": ["NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"],
    "expected_total_subscriptions": len(WATCHLIST) + 2, "configuration_source": "PROJECT_DOTENV_OR_PROCESS_ENV",
    "live_orders_enabled": False, "entry_authorized": False},
   "scanner_expected_symbols": len(scanner_symbols),
  "scanner_fresh_quotes": scanner_audit.get("fresh_quotes", 0),
  "scanner_missing_1m_symbols": scanner_audit.get("symbols_missing_1m", []),
  "scanner_missing_5m_symbols": scanner_audit.get("symbols_missing_5m", []),
  "scanner_missing_5m_reasons": scanner_audit.get("symbols_missing_5m_reasons", {}),
  "scanner_missing_15m_symbols": scanner_audit.get("symbols_missing_15m", []),
  "scanner_15m_derived_symbols": scanner_audit.get("symbols_using_15m_5m_fallback", []),
  "last_message_at": last_message,
  "last_message_age_seconds": last_message_age,
  "last_error": socket_state.get("last_error"),
  "messages_received": int(socket_state.get("messages_received") or 0),
  "symbols_expected": expected,
  "symbols_seen": int(socket_state.get("symbols_seen") or 0),
  "fresh_quote_symbols": fresh_quotes,
  "fresh_last_trade_symbols": fresh_trades,
  "equity_fresh_last_trade_symbols": equity_fresh_trades,
  "equity_expected_trade_symbols": len(equity_trade_symbols),
  "index_fresh_last_trade_symbols": index_fresh_trades,
  "index_expected_trade_symbols": len(index_symbols),
  "index_missing_last_trade_symbols": [
   s for s in index_symbols if (symbols.get(s) or {}).get("last_trade_fresh") is not True
  ],
  "quote_coverage_pct": round(fresh_quotes / expected * 100, 1) if expected else 0.0,
  "last_trade_coverage_pct": round(fresh_trades / expected * 100, 1) if expected else 0.0,
  "local_1m_candle_symbols": int(socket_state.get("local_1m_candle_symbols") or 0),
  "local_5m_candle_symbols": int(socket_state.get("local_5m_candle_symbols") or 0),
  "local_15m_candle_symbols": int(socket_state.get("local_15m_candle_symbols") or 0),
  "local_1m_completed_symbols": int(socket_state.get("local_1m_completed_symbols") or 0),
  "local_5m_completed_symbols": int(socket_state.get("local_5m_completed_symbols") or 0),
  "local_15m_completed_symbols": int(socket_state.get("local_15m_completed_symbols") or 0),
  "candle_diagnostics": dict(socket_state.get("candle_diagnostics") or {}),
  "symbols": rows,
  "candle_construction_progress": {
   "mode": "SEQUENTIAL",
   "active_symbol": (socket_state.get("candle_build_progress") or {}).get("active_symbol"),
   "last_symbol": (socket_state.get("candle_build_progress") or {}).get("last_symbol"),
   "stage": (socket_state.get("candle_build_progress") or {}).get("stage", "IDLE"),
   "initial_pass_complete": initial_candle_pass_complete,
   "initial_pass_symbols_checked": int(candle_build_progress.get("initial_pass_symbols_checked") or 0),
   "timeframe_symbols_checked": dict(candle_build_progress.get("timeframe_symbols_checked") or {"1m": 0, "5m": 0, "15m": 0}),
   "validation": dict(candle_build_progress.get("validation") or {}),
   "initial_pass_started_at": candle_build_progress.get("initial_pass_started_at"),
   "initial_pass_completed_at": candle_build_progress.get("initial_pass_completed_at"),
   "phase_timings": dict(candle_build_progress.get("phase_timings") or {}),
   "between_passes_ms": dict(candle_build_progress.get("between_passes_ms") or {}),
   "cycle_timing": dict(candle_build_progress.get("cycle_timing") or {}),
   "total_symbols": len(scanner_symbols),
   "coverage_total_symbols": len(scanner_symbols),
   "completed_symbols": {
    timeframe: sum(1 for symbol in scanner_symbols
                   if int(((symbols.get(symbol) or {}).get("candles") or {}).get(timeframe, {}).get("completed_candles") or 0) > 0)
    for timeframe in ("1m", "5m", "15m")
   },
   "percentages": {
    timeframe: round(100 * sum(1 for symbol in scanner_symbols
                   if int(((symbols.get(symbol) or {}).get("candles") or {}).get(timeframe, {}).get("completed_candles") or 0) > 0)
                   / max(1, len(scanner_symbols)), 1)
    for timeframe in ("1m", "5m", "15m")
   },
   "diagnostic_reason_counts": {
    timeframe: {
     reason: sum(
      1 for symbol in scanner_symbols
      if (((symbols.get(symbol) or {}).get("candles") or {}).get(timeframe) or {}).get("construction_diagnostic", {}).get("reason") == reason
     )
     for reason in sorted({
      str(((((symbols.get(symbol) or {}).get("candles") or {}).get(timeframe) or {}).get("construction_diagnostic") or {}).get("reason") or "UNKNOWN")
      for symbol in scanner_symbols
     })
    }
    for timeframe in ("5m", "15m")
   },
   "worker_count": 1,
   "description": "One worker processes all symbols in three universe-wide passes: inspect 1m socket sources, aggregate 5m from exact completed 1m sources, then aggregate 15m from exact completed 5m sources. Only after all 15m symbols are processed does it validate all timeframes. Processed/checked counts are audit coverage, not successful candle counts. Output counts separately report symbols with at least one completed candle; recent-valid and continuity counts are separate. Missing candles are never synthesized.",
  },
  "candle_quality_coverage": candle_quality_coverage,
  "candle_missing_symbols": {
   timeframe: [
    symbol for symbol in scanner_symbols
    if int((((symbols.get(symbol) or {}).get("candles") or {}).get(timeframe) or {}).get("completed_candles") or 0) <= 0
   ]
   for timeframe in ("1m", "5m", "15m")
  },
  "candle_missing_symbols_status": (
   "COMPLETE" if initial_candle_pass_complete
   else "WAITING_FOR_1M_SOURCE" if candle_build_progress.get("stage") == "WAITING_FOR_1M_SOURCE"
   else "BUILDING"
  ),
  "candle_missing_symbols_note": (
   "Read-only local-candle coverage across all subscribed symbols. Missing candles are never synthesized and never pause the automatic scanner."
  ),
  "rest_requests_made": 0,
  "entry_authorized": False,
  "live_orders_enabled": False,
  "note": "Scanner candle coverage may use fresh validated FYERS history bootstrap or locally aggregated socket bars; provenance remains separate. This endpoint reads in-memory caches only and makes no REST calls, synthesizes no candles, and grants no entry authority.",
 }


def _start_data_feed_quality_check(socket_state, *, now_epoch=None, expected_symbols=None):
 """Begin a fresh observation window without touching the existing socket."""
 import time
 now = time.time() if now_epoch is None else float(now_epoch)
 scanner_symbols = list(expected_symbols) if expected_symbols is not None else (
  list(WATCHLIST.values()) + ["NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"]
 )
 with _DATA_FEED_CHECK_LOCK:
  global _DATA_FEED_CHECK
  _DATA_FEED_CHECK = {
   "started_at": now,
   "deadline": now + _DATA_FEED_CHECK_TIMEOUT_SECONDS,
   "expected_symbols": scanner_symbols,
   "baseline_messages_received": int(socket_state.get("messages_received") or 0),
  }
  return {
   "status": "RUNNING" if socket_state.get("connected") else "DISCONNECTED",
   "started_at": now, "timeout_seconds": int(_DATA_FEED_CHECK_TIMEOUT_SECONDS),
   "expected_symbols": len(scanner_symbols), "connected": bool(socket_state.get("connected")),
   "socket_restarted": False, "rest_requests_made": 0,
   "entry_authorized": False, "live_orders_enabled": False,
  }


def start_automatic_data_feed_quality_check():
 """Start a fresh observation window as soon as the FYERS socket connects."""
 from services.fyers_data_socket import snapshot as socket_snapshot
 state = socket_snapshot()
 if not state.get("connected"):
  return {"status": "WAITING_FOR_SOCKET", "connected": False,
          "socket_restarted": False, "rest_requests_made": 0,
          "entry_authorized": False, "live_orders_enabled": False}
 return _start_data_feed_quality_check(state)


def _apply_fresh_data_feed_check(payload, socket_state, *, now_epoch=None):
 """Evaluate only live quotes received after the explicit start action."""
 import time
 now = time.time() if now_epoch is None else float(now_epoch)
 with _DATA_FEED_CHECK_LOCK:
  check = dict(_DATA_FEED_CHECK) if _DATA_FEED_CHECK else None
 if not check:
  payload.update({
   "fresh_check_status": "NOT_STARTED", "fresh_check_progress_pct": 0,
   "fresh_check_quotes": 0, "fresh_check_expected_symbols": 0,
   "fresh_check_missing_symbols": [], "fresh_check_started_at": None,
   "fresh_check_elapsed_seconds": None,
   "fresh_check_reason": "Press Start fresh check to begin a new live-observation window.",
  })
  return payload
 started = float(check["started_at"])
 expected = list(check["expected_symbols"])
 health = socket_state.get("symbol_health") or {}
 fresh_after_start, missing = [], []
 for symbol in expected:
  row = health.get(symbol) or {}
  received = row.get("quote_received_at")
  try:
   received = float(received) if received is not None else None
  except (TypeError, ValueError, OverflowError):
   received = None
  if received is not None and received > started and 0 <= now-received <= 15.0:
   fresh_after_start.append(symbol)
  else:
   missing.append(symbol)
 message_at = socket_state.get("last_message_at")
 try:
  if isinstance(message_at, str):
   message_at = datetime.fromisoformat(message_at.replace("Z","+00:00")).timestamp()
  message_at = float(message_at) if message_at is not None else None
 except (TypeError, ValueError, OverflowError):
  message_at = None
 message_after_start = (
  message_at is not None and message_at > started and 0 <= now-message_at <= 15.0
  and int(socket_state.get("messages_received") or 0) > int(check.get("baseline_messages_received") or 0)
 )
 connected = bool(socket_state.get("connected"))
 recovery = bool(socket_state.get("recovery_required"))
 market_session = _nse_feed_session(now)
 market_closed = market_session.get("is_closed") is True
 elapsed = max(0.0, now-started)
 if not connected:
  status, reason = "DISCONNECTED", "FYERS WebSocket is disconnected; this check did not restart it."
 elif recovery:
  status, reason = "DEGRADED", "WebSocket transport recovery is still in progress."
 elif not missing and message_after_start:
  status, reason = "VALID", "Every expected symbol produced a fresh live quote after this check started."
 elif market_closed and missing:
  status, reason = "MARKET_CLOSED", "NSE regular session is closed; fresh post-start quotes are not expected. The observation can recover when the market reopens."
 elif now >= float(check["deadline"]):
  status, reason = "DEGRADED", f"Timed out after {int(_DATA_FEED_CHECK_TIMEOUT_SECONDS)} seconds; {len(missing)} expected symbols did not produce a fresh post-start quote. This result remains recoverable if missing symbols later send fresh quotes."
 else:
  status, reason = "RUNNING", f"Waiting for fresh post-start quotes: {len(fresh_after_start)} / {len(expected)} symbols observed."
 result = {
  "fresh_check_status": status,
  "fresh_check_progress_pct": round(len(fresh_after_start)/len(expected)*100,1) if expected else 0.0,
  "fresh_check_quotes": len(fresh_after_start),
  "fresh_check_expected_symbols": len(expected),
  "fresh_check_missing_symbols": missing,
  "fresh_check_started_at": started,
  "fresh_check_elapsed_seconds": round(elapsed,1),
  "fresh_check_message_after_start": message_after_start,
  "fresh_check_reason": reason,
  "fresh_check_timed_out": bool(now >= float(check["deadline"]) and missing and not market_closed),
  "fresh_check_timeout_recoverable": True,
  "fresh_check_socket_restarted": False,
  "entry_authorized": False,
  "live_orders_enabled": False,
 }
 payload.update(result)
 return payload


@router.post('/data-feed/quality/start')
def start_data_feed_quality_check():
 """Start a fresh live-data check without disconnecting FYERS."""
 from services.fyers_data_socket import snapshot as socket_snapshot
 result = _start_data_feed_quality_check(socket_snapshot())
 result["message"] = (
  "Fresh check started against the existing FYERS WebSocket; no reconnect was attempted."
  if result["connected"] else
  "FYERS is disconnected. The check is marked DISCONNECTED; no reconnect was attempted."
 )
 return result


def _apply_scanner_startup_readiness(payload):
 """Require the global feed-quality gate before declaring scanner startup ready."""
 connected = payload.get("transport_connected") is True
 recovering = payload.get("recovery_required") is True or payload.get("reconnect_gap_detected") is True
 if not connected or recovering:
  status = "WAITING_FOR_SOCKET"
  reason = "Waiting for a stable FYERS read-only socket connection."
 elif (
  payload.get("live_feed_status") not in {"HEALTHY", "VALID"}
  or payload.get("scanner_feed_status") != "VALID"
  or (
   payload.get("status") not in {"HEALTHY", "VALID"}
   and not (
    payload.get("status") == "DEGRADED"
    and payload.get("scanner_preparation_status") == "DEGRADED"
    and payload.get("scanner_preparation_symbols_ready") == []
   )
  )
 ):
  status = "WAITING_FOR_DATA_QUALITY"
  reason = (
   payload.get("reason")
   or "Waiting for the global transport checks to become VALID."
  )
 else:
  status = "READY"
  reason = "Global Data Feed Quality is VALID. Scanner may run; candidate-level checks still apply."
 payload["scanner_startup_status"] = status
 payload["scanner_startup_reason"] = reason
 payload["scanner_startup_entry_authorized"] = False
 payload["live_orders_enabled"] = False
 return payload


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
 """Inspect feed health without doing history or candle work on the request path."""
 from services.fyers_data_socket import snapshot as socket_snapshot
 from services.fyers_rest_telemetry import snapshot as rest_usage_snapshot
 from services.scanner_history_preload import snapshot as rolling_history_preload_snapshot
 from services.rolling_indicators import snapshot as rolling_indicator_snapshot
 from services.market_data import WATCHLIST

 # STRICT LIVE-LOCK ISOLATION:
 # This diagnostic endpoint must never call fyers_data_socket.snapshot().
 # That function copies mutable live state while holding the socket/candle
 # state lock. Without an independently published immutable snapshot, a fresh
 # read cannot be made safely here without contending with live writers.
 # Fail closed rather than acquiring the protected lock or reading live
 # dictionaries without synchronization.
 with _DATA_FEED_SOCKET_SNAPSHOT_LOCK:
  state = copy.deepcopy(_DATA_FEED_SOCKET_SNAPSHOT_CACHE)
 if state is None:
  return {
   "status": "DIAGNOSTICS_UNAVAILABLE",
   "live_feed_status": "UNKNOWN",
   "transport_connected": None,
   "recovery_required": None,
   "reason": (
    "No independently published diagnostic snapshot is available. "
    "The dashboard did not acquire the live socket/candle lock; "
    "transport and candle status are intentionally not inferred."
   ),
   "diagnostic_snapshot_available": False,
   "diagnostic_snapshot_source": "INDEPENDENT_CACHE_ONLY",
   "socket_lock_acquired": False,
   "entry_authorized": False,
   "live_orders_enabled": False,
  }
 payload = _build_data_feed_quality(state)
 payload["diagnostic_snapshot_available"] = True
 payload["diagnostic_snapshot_source"] = "INDEPENDENT_CACHE_ONLY"
 payload["socket_lock_acquired"] = False

 # This endpoint is a read-only observer. It consumes only outcomes already
 # recorded by the scanner; it never invokes preparation, history, candle
 # snapshots, REST, or any socket/candle API.
 from services.scanner_data_preparation import readiness_snapshot
 preparation = readiness_snapshot(list(WATCHLIST.values()))
 # Keep dashboard keys in the configured display-symbol namespace while the
 # preparation cache itself remains keyed by canonical FYERS instrument symbols.
 _prepared_rows = preparation.get("per_symbol") or {}
 _prepared_failures = preparation.get("symbols_with_stage_failures") or {}
 preparation["per_symbol"] = {}
 preparation["symbols_with_stage_failures"] = {}
 for _display_symbol, _fyers_symbol in WATCHLIST.items():
  _row = _prepared_rows.get(_fyers_symbol)
  if _row is not None:
   _row["symbol"] = _display_symbol
   preparation["per_symbol"][_display_symbol] = _row
  if _fyers_symbol in _prepared_failures:
   preparation["symbols_with_stage_failures"][_display_symbol] = _prepared_failures[_fyers_symbol]

 # Keep global transport readiness independent from per-symbol preparation.
 # The scanner's startup gate consumes the transport status; candidate-level
 # preparation is displayed separately and remains per-symbol.
 transport_valid = (
  payload.get("live_feed_status") in {"HEALTHY","VALID"}
  and payload.get("transport_connected") is True
  and payload.get("recovery_required") is not True
  and payload.get("reconnect_gap_detected") is not True
 )
 if payload.get("market_session", {}).get("is_closed") is not True and transport_valid:
  payload["status"] = "VALID"
  payload["reason"] = (
   "Global Data Feed Quality is VALID: WebSocket connected, recovery clear, "
   "quote stream fresh and message queue healthy. Per-symbol preparation is reported separately."
  )

 payload["scanner_feed_status"] = "VALID" if transport_valid else str(payload.get("live_feed_status") or "UNKNOWN")
 payload["scanner_feed_reason"] = (
  "Global transport checks passed; per-symbol preparation remains candidate-scoped."
  if transport_valid else payload.get("reason")
 )
 payload["scanner_preparation_status"] = preparation.get("status", "NOT_EVALUATED")
 payload["scanner_preparation_symbols_ready"] = list(preparation.get("symbols_ready") or [])
 payload["scanner_preparation_symbols_failed"] = dict(preparation.get("symbols_with_stage_failures") or {})
 payload["data_preparation"] = preparation
 payload = _apply_fresh_data_feed_check(payload, state)

 # Preparation remains a per-symbol diagnostic. It must never override the
 # explicit global 15m construction gate below.
 if (
  preparation.get("status") == "DEGRADED"
  and not preparation.get("symbols_ready")
  and preparation.get("symbols_prepared", 0) == 0
 ):
  payload["preparation_summary_reason"] = (
   "No symbol has passed Data Preparation yet; per-symbol failures remain isolated."
  )
 elif preparation.get("symbols_ready"):
  payload["preparation_summary_reason"] = (
   str(len(preparation.get("symbols_ready") or []))
   + " symbol(s) passed Data Preparation; failures remain isolated per symbol."
  )

 # Global Data Feed Quality requires BOTH healthy transport and completion of
 # the existing initial 15m construction pass. This is a read-only decision
 # over the already-published socket snapshot; it does not call or alter the
 # socket, locks, ticks, or any candle builder.
 fifteen_minute_construction_complete = (
  (payload.get("candle_construction_gate") or {}).get("initial_15m_construction_complete") is True
 )
 market_closed = payload.get("market_session", {}).get("is_closed") is True
 if market_closed:
  payload["status"] = "MARKET_CLOSED"
 elif not transport_valid:
  # Preserve the transport failure/degraded status and its diagnostic reason.
  payload["scanner_feed_status"] = str(payload.get("live_feed_status") or "UNKNOWN")
 elif not fifteen_minute_construction_complete:
  payload["status"] = "DEGRADED"
  payload["reason"] = (
   "Transport checks passed, but global Data Feed Quality is waiting for "
   "the initial 15-minute candle construction pass to complete."
  )
  payload["scanner_feed_status"] = "WAITING_FOR_15M_CONSTRUCTION"
  payload["scanner_feed_reason"] = payload["reason"]
 else:
  payload["status"] = "VALID"
  payload["reason"] = (
   "Global Data Feed Quality is VALID: WebSocket transport is healthy and "
   "the initial 15-minute candle construction pass is complete."
  )
  payload["scanner_feed_status"] = "VALID"
  payload["scanner_feed_reason"] = payload["reason"]

 payload["fifteen_minute_construction_required_for_global_valid"] = True
 payload["fifteen_minute_construction_complete"] = fifteen_minute_construction_complete
 payload = _apply_scanner_startup_readiness(payload)
 payload["fyers_rest_usage"] = rest_usage_snapshot()
 payload["rolling_indicators"] = rolling_indicator_snapshot()
 payload["rolling_history_preload"] = rolling_history_preload_snapshot()
 payload["rolling_indicator_universe"] = list(WATCHLIST.values()) + ["NSE:NIFTY50-INDEX", "NSE:INDIAVIX-INDEX"]
 return payload

@router.get('/dashboard')
def dashboard():
 quotes,data_quality=_dashboard_quote_snapshot()
 market_indices=_socket_market_index_snapshot()
 intelligence=market_intelligence_snapshot()
 regime=intelligence.get("regime",{"regime":"UNKNOWN","entries_allowed":False,"reason":"MARKET_INTELLIGENCE_UNAVAILABLE"})
 return {'mode':'LOCAL_DEV_ONLY / PAPER','live_orders_enabled':False,'quotes':quotes,'market_indices':market_indices,'data_quality':data_quality,'positions':positions(),'performance':paper_performance(),'regime':regime,'market_session':intelligence.get("market_session"),'market_intelligence_source':intelligence.get("source"),'entry_authorized':False,'health':system_health(quotes),'journal':verify_chain(),'config_hash':canonical_hash(DEFAULT_PARAMETERS)}

@router.get('/paper/monitor')
def paper_trade_monitor():
 now=datetime.now(timezone.utc)
 opened=[p for p in positions() if p['status']=='OPEN']
 valid_symbols=[]
 for p in opened:
  try: valid_symbols.append(p['symbol'])
  except Exception: pass
 quote_map={}
 unavailable=[]
 if opened:
  try:
   for q in fetch_live_quotes(valid_symbols):
    try:
     depth=fetch_live_depth(q['fyers_symbol'])
     q=attach_market_depth(q,depth)
     quote_map[q['symbol']]=q
    except (MarketDataUnavailable,ValueError) as exc:
     unavailable.append({"symbol":q.get("symbol"),"reason":"FYERS_DEPTH_UNAVAILABLE: "+str(exc)})
  except (MarketDataUnavailable,ValueError) as exc:
   unavailable=[{"position_id":p["position_id"],"symbol":p["symbol"],"reason":str(exc)} for p in opened]
 # The chart is sourced independently from the single read-only FYERS socket.
 # It remains visible when a separate quote/depth refresh is unavailable.
 from services.fyers_data_socket import candle_snapshot, snapshot as socket_snapshot
 stream_state=socket_snapshot()
 stream_connected=bool(stream_state.get("connected") and not stream_state.get("recovery_required"))
 from services.paper_guardian_worker import snapshot as guardian_snapshot
 guardian_state=guardian_snapshot()
 management_actions=guardian_state.get("last_actions") or []
 opened=[p for p in positions() if p['status']=='OPEN']
 result=[]
 for p in opened:
  symbol=p['symbol']
  try:
   fyers_symbol=canonical_symbol(symbol)
   candles=candle_snapshot(fyers_symbol,1,completed_only=False)[-120:]
  except (ValueError,TypeError):
   fyers_symbol=None
   candles=[]
  health=(stream_state.get("symbol_health") or {}).get(fyers_symbol or "",{})
  chart_status=("LIVE" if stream_connected and health.get("quote_fresh") else
                "STALE" if candles else
                "RECOVERING" if stream_state.get("recovery_required") else "WAITING")
  chart_payload=[{
   "timestamp":int(bar["timestamp"]),
   "open":float(bar["open"]),"high":float(bar["high"]),
   "low":float(bar["low"]),"close":float(bar["close"]),
   "volume":float(bar.get("volume") or 0),
   "complete":bool(bar.get("complete")),
   "volume_baseline_valid":bool(bar.get("volume_baseline_valid")),
  } for bar in candles]
  q=quote_map.get(symbol)
  if not q or not q.get('quote_valid'):
   unavailable.append({"position_id":p["position_id"],"symbol":symbol,
                       "reason":"No valid two-sided FYERS quote for current mark; candle feed is reported separately."})
   result.append({**p,"current_price":None,"quote_source":"UNAVAILABLE",
    "unrealized_gross_pnl":None,"estimated_exit_costs":None,"unrealized_net_pnl":None,
    "target_progress_pct":0,"distance_to_stop_pct":None,"distance_to_target_pct":None,
    "time_open":"—","chart_candles":chart_payload,"chart_interval":"1m",
    "chart_source":"FYERS_WEBSOCKET","chart_status":chart_status,
    "chart_last_tick_age_seconds":health.get("last_trade_age_seconds")})
   continue
  side=p['side']; qty=int(p['quantity']); entry=Decimal(str(p['entry_price']))
  mark=Decimal(str(q['bid'] if side=='LONG' else q['ask']))
  gross=(mark-entry)*qty if side=='LONG' else (entry-mark)*qty
  costs=_estimate_position_exit_costs(entry,mark,qty,side)
  risk=abs(entry-Decimal(str(p.get('initial_stop_loss') or p['stop_loss'])))
  move=(mark-entry) if side=='LONG' else (entry-mark)
  progress=float(move/risk*Decimal('100')) if risk else 0.0
  stop_dist=abs(mark-Decimal(str(p['stop_loss'])))/mark*Decimal('100') if mark else Decimal('0')
  target_dist=abs(Decimal(str(p['target_price']))-mark)/mark*Decimal('100') if mark else Decimal('0')
  try: opened_at=parse_utc_datetime(p['opened_at']); elapsed=max(0,int((now-opened_at).total_seconds()))
  except (TypeError,ValueError): elapsed=0
  hours,rem=divmod(elapsed,3600); mins=rem//60
  result.append({**p,'current_price':str(mark),'quote_source':'FYERS',
   'unrealized_gross_pnl':str(gross),'estimated_exit_costs':str(costs),
   'unrealized_net_pnl':str(gross-costs),'target_progress_pct':round(progress,2),
   'distance_to_stop_pct':round(float(stop_dist),3),
   'distance_to_target_pct':round(float(target_dist),3),
   'time_open':(str(hours)+'h ' if hours else '')+str(mins)+'m',
   'chart_candles':chart_payload,'chart_interval':'1m',
   'chart_source':'FYERS_WEBSOCKET','chart_status':chart_status,
   'chart_last_tick_age_seconds':health.get("last_trade_age_seconds")})
 source='FYERS' if get_fyers_client() is not None else 'DISCONNECTED'
 return {'source':source,'data_access':'READ_ONLY','refresh_interval_seconds':5,
         'positions':result,'unavailable_positions':unavailable,
         'management_actions':management_actions,
         'management_actions_cycle_at':guardian_state.get("last_cycle_at"),
         'management_actions_cycles_completed':guardian_state.get("cycles_completed",0),
         'management_actions_worker_status':guardian_state.get("status","STOPPED"),
         'chart_feed':{'source':'FYERS_WEBSOCKET','interval':'1m',
          'connected':stream_connected,'recovery_required':bool(stream_state.get("recovery_required")),
          'live_orders_enabled':False}}
 
@router.get('/paper/candles')
def paper_candle_monitor(interval: int = 1):
 """Return cached FYERS WebSocket candles without REST requests."""
 if interval not in (1, 5, 15):
  interval = 1
 from services.fyers_data_socket import candle_snapshot, snapshot as socket_snapshot
 state=socket_snapshot()
 connected=bool(state.get("connected") and not state.get("recovery_required"))
 rows={}
 for p in positions():
  if p.get("status")!="OPEN":
   continue
  try:
   symbol=canonical_symbol(p["symbol"])
   candles=candle_snapshot(symbol,interval,completed_only=False)[-120:]
  except (KeyError,TypeError,ValueError):
   symbol=None
   candles=[]
  health=(state.get("symbol_health") or {}).get(symbol or "",{})
  rows[p["position_id"]]={
   "position":{key:p.get(key) for key in (
    "position_id","symbol","side","quantity","entry_price","stop_loss",
    "initial_stop_loss","target_price","status","opened_at"
   )},
   "candles":[{
    "timestamp":int(bar["timestamp"]),
    "open":float(bar["open"]),"high":float(bar["high"]),
    "low":float(bar["low"]),"close":float(bar["close"]),
    "volume":float(bar.get("volume") or 0),
    "complete":bool(bar.get("complete")),
    "volume_baseline_valid":bool(bar.get("volume_baseline_valid")),
   } for bar in candles],
   "status":"LIVE" if connected and health.get("quote_fresh") else
            "STALE" if candles else
            "RECOVERING" if state.get("recovery_required") else "WAITING",
   "last_tick_age_seconds":health.get("last_trade_age_seconds"),
  }
 return {"source":"FYERS_WEBSOCKET","interval":str(interval)+"m","interval_minutes":interval,"data_access":"LOCAL_SOCKET_CACHE",
         "connected":connected,"live_orders_enabled":False,"positions":rows}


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
    """Serve a complete configured-universe snapshot from the read-only FYERS socket."""
    import time
    from services.fyers_data_socket import quote_snapshot, depth_snapshot, snapshot as socket_snapshot

    stream = socket_snapshot()
    items = []
    now = time.time()
    stream_usable = bool(stream.get("connected") and not stream.get("recovery_required"))
    # Always return one row per configured equity. Disconnected/recovering
    # sockets show missing/stale values instead of hiding configured symbols.
    for name, fyers_symbol in WATCHLIST.items():
        quote = quote_snapshot(fyers_symbol, max_age_seconds=86400.0)
        if not quote:
            items.append({
                "symbol": name, "fyers_symbol": fyers_symbol,
                "ltp": None, "socket_fresh": False,
                "socket_age_seconds": None, "source": "FYERS_DATA_SOCKET",
            })
            continue

        received_at = float(quote.get("received_at") or now)
        age = max(0.0, now - received_at)
        socket_fresh = bool(stream_usable and age <= 15.0)
        depth = depth_snapshot(fyers_symbol, max_age_seconds=30.0)
        bids = (depth or {}).get("bids") or []
        asks = (depth or {}).get("asks") or []
        depth_valid = bool(depth and depth.get("valid") and bids and asks)
        # SymbolUpdate bid/ask is Level-1 only; do not represent it as five-level depth.
        bid = (depth or {}).get("bid") if depth_valid else quote.get("bid")
        ask = (depth or {}).get("ask") if depth_valid else quote.get("ask")
        try:
            bid_value, ask_value = float(bid), float(ask)
            midpoint = (bid_value + ask_value) / 2.0
            spread_pct = (
                round((ask_value - bid_value) / midpoint * 100.0, 4)
                if midpoint > 0 and ask_value >= bid_value else None
            )
        except (TypeError, ValueError, OverflowError):
            spread_pct = None
        depth_checked_at = (
            datetime.fromtimestamp(depth["received_at"], timezone.utc).isoformat()
            if depth else None
        )
        items.append({
            "symbol": name,
            "fyers_symbol": fyers_symbol,
            "ltp": quote.get("ltp"),
            "bid": bid,
            "ask": ask,
            "spread_pct": spread_pct,
            "bid_depth_qty": (depth or {}).get("bid_size") if depth_valid else None,
            "ask_depth_qty": (depth or {}).get("ask_size") if depth_valid else None,
            "bid_levels": bids if depth_valid else [],
            "ask_levels": asks if depth_valid else [],
            "depth_valid": depth_valid,
            "depth_fresh": depth_valid,
            "depth_status": "VALID" if depth_valid else "NOT_CHECKED",
            "depth_checked_at": depth_checked_at,
            "depth_source": "FYERS_DEPTH_SOCKET" if depth_valid else None,
            "depth_age_seconds": (depth or {}).get("age_seconds"),
            "change": quote.get("change"),
            "change_pct": quote.get("change_pct"),
            "volume": quote.get("volume"),
            "open": quote.get("open"),
            "high": quote.get("high"),
            "low": quote.get("low"),
            "previous_close": quote.get("previous_close"),
            "last_trade_timestamp": quote.get("last_trade_timestamp"),
            "received_at": received_at,
            "socket_age_seconds": round(age, 2),
            "socket_fresh": socket_fresh,
            "source": "FYERS_DATA_SOCKET",
        })
    return {
        "source": "FYERS_DATA_SOCKET",
        "status": stream.get("status"),
        "connected": stream_usable,
        "last_message_at": stream.get("last_message_at"),
        "fresh_symbols": sum(1 for item in items if item.get("socket_fresh")),
        "equity_universe_size": len(WATCHLIST),
        "equity_symbols_expected": len(WATCHLIST),
        "equity_symbols_returned": len(items),
        "index_symbols_expected": 2,
        "total_subscription_count": len(WATCHLIST) + 2,
        # Legacy symbols_expected remains equity-only for this equity-only endpoint.
        "symbols_expected": len(WATCHLIST),
        "symbols_returned": len(items),
        "universe_complete": len(items) == len(WATCHLIST),
        "items": items,
        "live_orders_enabled": False,
        "entry_authorized": False,
    }

@router.get('/quotes/stream')
def socket_quote_stream():
    """Push quote snapshots in bounded SSE sessions so shutdown can drain cleanly."""
    import json
    import time
    from services.fyers_data_socket import connection_snapshot

    def events():
        last_signature = None
        last_emit = 0.0
        stream_started = time.monotonic()
        yield "retry: 1000\n\n"
        # Use the lightweight transport snapshot here. The full socket snapshot
        # deep-copies candle/history/diagnostic state and is not appropriate for
        # a 20 Hz browser polling loop.
        while time.monotonic() - stream_started < _QUOTE_STREAM_MAX_SECONDS:
            stream_state = connection_snapshot()
            signature = (
                stream_state.get("status"),
                stream_state.get("connected"),
                stream_state.get("recovery_required"),
                stream_state.get("reconnect_gap_detected"),
                stream_state.get("feed_generation"),
            )
            now = time.monotonic()
            # Quote snapshots are intentionally capped at 1 Hz. Browser refresh
            # does not need to follow every individual tick/depth event.
            if signature != last_signature or now - last_emit >= 1.0:
                payload = socket_quotes()
                yield "data: " + json.dumps(payload, separators=(",", ":"), allow_nan=False) + "\n\n"
                last_signature = signature
                last_emit = now
            elif now - last_emit >= 10.0:
                yield ": keep-alive\n\n"
                last_emit = now
            time.sleep(0.25)

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )

@router.get('/dashboard/gold')
def gold_dashboard_snapshot():
    """Read-only operational snapshot for the enhanced control-centre UI."""
    with connect() as db:
        position_rows=[dict(r) for r in db.execute(
            "SELECT position_id,symbol,side,quantity,entry_price,stop_loss,target_price,status,opened_at,closed_at,gross_pnl,net_pnl,exit_price FROM positions ORDER BY opened_at DESC LIMIT 250"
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
    open_rows=[p for p in position_rows if p.get("status")=="OPEN"]
    closed_rows=[p for p in position_rows if p.get("status")=="CLOSED"]
    from services.risk import daily_paper_stats,active_position_stop_risk
    from services.paper_risk_config import (DAILY_LOSS_LIMIT_PCT, GLOBAL_ACTIVE_STOP_RISK_PCT,
        MAX_OPEN_POSITIONS, MAX_DAILY_LOSSES, RISK_PER_TRADE_PCT, CASH_UTILIZATION_CAP)
    risk_positions=positions()
    active_risk,risk_issues=active_position_stop_risk(risk_positions)
    daily=daily_paper_stats()
    daily_pnl=daily.get("realized_net_pnl",Decimal("0"))
    risk_data_issues=list(risk_issues)
    try:
        performance=paper_performance()
        balance=performance.get("balance")
        equity=Decimal(str(balance)) if balance is not None else None
        if equity is not None and (not equity.is_finite() or equity<=0):
            equity=None
            risk_data_issues.append("PAPER_ACCOUNT_EQUITY_INVALID")
    except (RuntimeError,TypeError,ValueError,ArithmeticError):
        performance={}
        equity=None
        risk_data_issues.append("PAPER_CAPITAL_UNAVAILABLE")
    capital_configured=bool(performance.get("capital_configured")) and equity is not None
    if not capital_configured:
        risk_data_issues.append("PAPER_STARTING_CAPITAL_NOT_CONFIGURED")
    if equity is not None:
        global_cap=equity*GLOBAL_ACTIVE_STOP_RISK_PCT/Decimal("100")
        # Match the entry risk engine: the daily loss budget is based on
        # start-of-day equity, not the current balance after today's P&L.
        day_start_equity=max(Decimal("0"),equity-daily_pnl)
        daily_cap=day_start_equity*DAILY_LOSS_LIMIT_PCT/Decimal("100")
        global_remaining=max(Decimal("0"),global_cap-active_risk)
        daily_remaining=max(Decimal("0"),daily_cap+daily_pnl)
    else:
        global_cap=daily_cap=global_remaining=daily_remaining=None
    risk_snapshot={
        "equity":str(equity) if equity is not None else None,
        "capital_configured":capital_configured,
        "active_stop_risk":str(active_risk),
        "global_active_risk_limit":str(global_cap) if global_cap is not None else None,
        "global_risk_remaining":str(global_remaining) if global_remaining is not None else None,
        "daily_realized_pnl":str(daily_pnl),
        "daily_loss_limit":str(daily_cap) if daily_cap is not None else None,
        "daily_loss_remaining":str(daily_remaining) if daily_remaining is not None else None,
        "losing_trades_today":daily.get("losing_trades"),
        "risk_data_status":"INSUFFICIENT_DATA" if risk_data_issues or not daily.get("journal_available") else "ESTIMATED_FROM_PAPER_LEDGER",
        "risk_data_issues":list(dict.fromkeys(risk_data_issues)),
        "policy":{"risk_per_trade_pct":str(RISK_PER_TRADE_PCT),"daily_loss_limit_pct":str(DAILY_LOSS_LIMIT_PCT),
            "max_daily_losses":MAX_DAILY_LOSSES,"max_open_positions":MAX_OPEN_POSITIONS,
            "global_active_stop_risk_pct":str(GLOBAL_ACTIVE_STOP_RISK_PCT),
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
 current_positions=positions()
 from services.portfolio_observations import (current_5m_bar_observation,
     build_portfolio_liquidity_book,build_pairwise_correlation_matrix)
 active_bar=current_5m_bar_observation(symbol)
 liquidity_book=build_portfolio_liquidity_book(current_positions,{"symbol":q["symbol"],
     "side":side,"quantity":req.quantity,"quote":q,"active_bar":active_bar})
 correlation_matrix=build_pairwise_correlation_matrix(
     [p["symbol"] for p in current_positions if p["status"]=="OPEN"]+[q["symbol"]])
 observed_spread_bps=str(Decimal(str(q["spread_pct"]))*Decimal("100"))
 risk=assess_new_entry(req.quantity,str(entry),req.stop_loss,current_positions,target_price=req.target_price,
     side=side,symbol=q["symbol"],sector=SECTOR_MAP.get(q["symbol"]),
     liquidity_positions=liquidity_book,observed_spread_bps=observed_spread_bps,
     correlation_matrix=correlation_matrix)
 if not risk['approved']:raise HTTPException(409,{'message':'Risk approval rejected','risk':risk})
 if req.strategy_managed:
  raise HTTPException(400,'Strategy-managed entries must originate from the governed strategy scanner.')
 master=load_instrument_tick_sizes()
 symbol_key=display_symbol(symbol)
 if not master.get("valid") or symbol_key not in master.get("tick_sizes",{}):
  raise HTTPException(409,{'message':'A valid reviewed FYERS instrument master entry is required.','instrument_master':master})
 from services.entry_authority import authorize_paper_entry
 from core.spec_controls import is_tick_aligned
 authority=authorize_paper_entry(quote=q,risk_model_status="INSUFFICIENT_DATA",
     phase="PHASE_1_VALIDATION",instrument_valid=True,candles_complete=False,
     entry_kind="MANUAL",candles_required=False)
 if not authority["authorized"]:
  raise HTTPException(409,{'message':'Central paper-entry authority blocked the entry','authority':authority})
 tick=master["tick_sizes"][symbol_key]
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
  symbol=canonical_symbol(p['symbol'])
  q=next((x for x in fetch_live_quotes([symbol]) if x['fyers_symbol']==symbol),None)
  if q:q=attach_market_depth(q,fetch_live_depth(symbol))
 except (MarketDataUnavailable,ValueError) as exc:
  raise HTTPException(503,str(exc))
 if not q or not q.get('quote_valid'):raise HTTPException(409,'A valid live FYERS bid and ask are required to close this paper position.')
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
