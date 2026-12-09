"""Concurrency regression tests for the read-only feed and automatic scanner."""
import sys
import threading
import time
import types

from services import fyers_data_socket as socket
from services import research_scanner_worker as scanner


def test_concurrent_socket_start_requests_create_only_one_sdk_socket(monkeypatch):
    socket.stop_fyers_data_socket()
    monkeypatch.setattr(socket, "_socket", None)
    monkeypatch.setattr(socket, "_thread", None)
    monkeypatch.setattr(socket, "load_session_candles", lambda: {})
    monkeypatch.setattr(
        "services.fyers_connection.get_fyers_socket_access_token",
        lambda: "read-only-test-token",
    )

    connect_entered = threading.Event()
    release_connect = threading.Event()
    created = []

    class FakeDataSocket:
        def __init__(self, **kwargs):
            created.append(self)
            self.kwargs = kwargs

        def connect(self):
            connect_entered.set()
            release_connect.wait(timeout=2)

        def close_connection(self):
            release_connect.set()

    package = types.ModuleType("fyers_apiv3")
    websocket_package = types.ModuleType("fyers_apiv3.FyersWebsocket")
    websocket_package.data_ws = types.SimpleNamespace(FyersDataSocket=FakeDataSocket)
    package.FyersWebsocket = websocket_package
    monkeypatch.setitem(sys.modules, "fyers_apiv3", package)
    monkeypatch.setitem(sys.modules, "fyers_apiv3.FyersWebsocket", websocket_package)

    results = []
    callers = [
        threading.Thread(target=lambda: results.append(socket.start_fyers_data_socket()))
        for _ in range(2)
    ]
    for caller in callers:
        caller.start()
    for caller in callers:
        caller.join(timeout=1)

    assert all(not caller.is_alive() for caller in callers)
    assert connect_entered.wait(timeout=0.5)
    assert len(created) == 1
    assert socket.snapshot()["status"] in {"CONNECTING", "BOOTSTRAPPING", "CONNECTED"}

    socket.stop_fyers_data_socket()
    release_connect.set()


def test_slow_candle_persistence_does_not_block_live_quote_snapshots(monkeypatch):
    now = int(time.time())
    persist_entered = threading.Event()
    release_persist = threading.Event()
    monkeypatch.setattr(socket, "_stopping", threading.Event())
    monkeypatch.setattr(socket, "time", time)
    monkeypatch.setattr(socket, "_update_candles", lambda *args, **kwargs: [
        (5, {
            "timestamp": now - 300, "open": 100.0, "high": 101.0,
            "low": 99.0, "close": 100.5, "volume": 100,
            "ticks": 2, "volume_baseline_valid": True,
            "volume_integrity_invalidated": False,
            "volume_source": "TEST", "timestamp_source": "TEST",
            "contiguous_from_previous": True,
        })
    ])

    def slow_persist(*args, **kwargs):
        persist_entered.set()
        release_persist.wait(timeout=2)
        return 1

    monkeypatch.setattr(socket, "save_completed_candles", slow_persist)
    with socket._LOCK:
        socket._quotes.clear()
        socket._last_trade_timestamp.clear()
        socket._state.update(connected=True, recovery_required=False)
    message = {
        "type": "sf", "symbol": "NSE:RELIANCE-EQ", "ltp": 100.5,
        "last_traded_time": now, "vol_traded_today": 100,
        "bid_price": 100.4, "ask_price": 100.6,
    }
    callback = threading.Thread(target=socket.handle_message, args=(message,))
    callback.start()
    assert persist_entered.wait(timeout=0.5)

    started = time.monotonic()
    quote = socket.quote_snapshot("NSE:RELIANCE-EQ")
    elapsed = time.monotonic() - started
    assert quote is not None
    assert quote["ltp"] == 100.5
    assert elapsed < 0.25

    release_persist.set()
    callback.join(timeout=1)
    assert not callback.is_alive()


def test_quote_snapshot_remains_available_while_scanner_owns_scan_slot():
    acquired = threading.Event()
    release = threading.Event()

    def long_scan_owner():
        assert scanner.acquire_scan_slot() is True
        acquired.set()
        release.wait(timeout=2)
        assert scanner.release_scan_slot() is True

    worker = threading.Thread(target=long_scan_owner)
    worker.start()
    assert acquired.wait(timeout=0.5)
    try:
        with socket._LOCK:
            socket._quotes["NSE:RELIANCE-EQ"] = {
                "symbol": "NSE:RELIANCE-EQ", "ltp": 100.0,
                "received_at": time.time(), "source": "FYERS_DATA_SOCKET",
            }
            socket._state.update(connected=True, recovery_required=False)
        assert socket.quote_snapshot("NSE:RELIANCE-EQ")["ltp"] == 100.0
    finally:
        release.set()
        worker.join(timeout=1)
    assert not worker.is_alive()


def test_socket_reconnect_during_scan_invalidates_old_quote_without_unlocking_scan():
    socket._stopping.clear()
    socket._recovery_cancel.clear()
    assert scanner.acquire_scan_slot() is True
    try:
        with socket._LOCK:
            socket._quotes["NSE:RELIANCE-EQ"] = {
                "symbol": "NSE:RELIANCE-EQ", "ltp": 100.0,
                "received_at": time.time(), "source": "FYERS_DATA_SOCKET",
            }
            socket._state.update(connected=True, recovery_required=False)
        socket._on_error(RuntimeError("simulated transport loss"))
        assert socket.quote_snapshot("NSE:RELIANCE-EQ") is None
        assert socket.snapshot()["recovery_required"] is True
        # The transport reconnect cannot release or duplicate the scanner slot.
        assert scanner.acquire_scan_slot() is False
    finally:
        assert scanner.release_scan_slot() is True


def test_two_simultaneous_scan_requests_cannot_acquire_duplicate_scan_slots():
    barrier = threading.Barrier(3)
    results = []
    result_lock = threading.Lock()

    def request_slot():
        barrier.wait(timeout=1)
        acquired = scanner.acquire_scan_slot()
        with result_lock:
            results.append(acquired)
        if acquired:
            time.sleep(0.05)
            assert scanner.release_scan_slot() is True

    threads = [threading.Thread(target=request_slot) for _ in range(2)]
    for thread in threads:
        thread.start()
    barrier.wait(timeout=1)
    for thread in threads:
        thread.join(timeout=1)

    assert all(not thread.is_alive() for thread in threads)
    assert sorted(results) == [False, True]
