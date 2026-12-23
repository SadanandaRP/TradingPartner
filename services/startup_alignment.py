"""Align authenticated FYERS startup workers to a five-minute wall-clock boundary."""
from __future__ import annotations
import logging, threading
from datetime import datetime
from zoneinfo import ZoneInfo
_IST=ZoneInfo("Asia/Kolkata")
_LOCK=threading.RLock()
_STOP=threading.Event()
_APP_STARTED_AT=None
_SCHEDULED=False
_LAUNCHED=False
_SCHEDULER_THREAD=None
_LOGGER=logging.getLogger("tradingpartner.startup_alignment")

def initialize_startup_alignment():
    global _APP_STARTED_AT,_SCHEDULED,_LAUNCHED,_SCHEDULER_THREAD
    with _LOCK:
        _STOP.clear(); _APP_STARTED_AT=datetime.now(_IST)
        _SCHEDULED=False; _LAUNCHED=False; _SCHEDULER_THREAD=None
    return {"status":"WAITING_FOR_AUTH","app_started_at":_APP_STARTED_AT.isoformat()}

def _next_boundary(now):
    return datetime.fromtimestamp((int(now.timestamp()//300)+1)*300,_IST)

def _start_worker(name,target):
    def run():
        try: target()
        except Exception: _LOGGER.exception("Aligned startup worker failed: %s",name)
    thread=threading.Thread(target=run,name=f"TradingPartnerAlignedStart-{name}",daemon=True)
    thread.start()
    return thread

def _start_socket_only():
    from services.fyers_data_socket import start_fyers_data_socket
    start_fyers_data_socket()

def _launch_at_boundary(boundary):
    global _LAUNCHED,_SCHEDULED
    if _STOP.wait(max(0.0,(boundary-datetime.now(_IST)).total_seconds())): return
    from services.fyers_connection import is_fyers_authenticated
    if not is_fyers_authenticated():
        with _LOCK: _SCHEDULED=False
        _LOGGER.warning("FYERS auth expired before aligned startup; waiting for re-authentication.")
        return
    with _LOCK:
        if _STOP.is_set() or _LAUNCHED: return
        _LAUNCHED=True; _SCHEDULED=False
    from services.fyers_data_socket import start_fyers_data_socket
    from services.scanner_history_preload import start_history_preload_worker
    _start_worker("socket",start_fyers_data_socket)
    _start_worker("history",start_history_preload_worker)
    _LOGGER.info("Launched FYERS socket and history workers at %s",boundary.isoformat())

def schedule_authenticated_startup():
    global _SCHEDULED,_LAUNCHED,_SCHEDULER_THREAD
    with _LOCK:
        if _STOP.is_set(): return {"status":"STOPPING"}
        if _LAUNCHED:
            _start_worker("socket-reauth",_start_socket_only)
            return {"status":"SOCKET_REAUTH_RESTART"}
        if _SCHEDULED: return {"status":"ALREADY_SCHEDULED"}
        boundary=_next_boundary(datetime.now(_IST)); _SCHEDULED=True
        _SCHEDULER_THREAD=threading.Thread(target=_launch_at_boundary,args=(boundary,),
            name="TradingPartnerStartupAlignment",daemon=True)
        _SCHEDULER_THREAD.start()
    return {"status":"SCHEDULED","boundary_at":boundary.isoformat(),
            "app_started_at":_APP_STARTED_AT.isoformat() if _APP_STARTED_AT else None}

def stop_startup_alignment():
    _STOP.set()
    with _LOCK: thread=_SCHEDULER_THREAD
    if thread and thread.is_alive() and thread is not threading.current_thread(): thread.join(timeout=0.5)
    return {"scheduler_alive":bool(thread and thread.is_alive())}
