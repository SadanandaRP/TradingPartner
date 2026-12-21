import os
import socket
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
import webbrowser
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")

BASE_URL = "http://127.0.0.1:8501"
HEALTH_URL = BASE_URL + "/healthz"
DASHBOARD_URL = BASE_URL + "/"
FYERS_LOGIN_URL = BASE_URL + "/api/fyers/login"


def wait_for_server(process, timeout_seconds=30):
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("TradingPartner server exited before startup completed.")
        try:
            with urllib.request.urlopen(HEALTH_URL, timeout=1) as response:
                if response.status == 200:
                    return True
        except (OSError, urllib.error.URLError):
            time.sleep(0.25)
    raise TimeoutError("TradingPartner did not become healthy within 30 seconds.")


def _assert_dashboard_port_available():
    """Prevent an older server from being mistaken for this launch's child."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.settimeout(0.5)
        if probe.connect_ex(("127.0.0.1", 8501)) == 0:
            raise RuntimeError("TradingPartner is already responding on 127.0.0.1:8501. Stop the existing process before launching the updated app.")


def main():
    _assert_dashboard_port_available()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app:app",
            "--host",
            "127.0.0.1",
            "--port",
            "8501",
            # Do not let idle dashboard/API connections hold Ctrl+C shutdown
            # open indefinitely. Active requests get up to twenty seconds.
            "--timeout-graceful-shutdown",
            "20",
            "--timeout-keep-alive",
            "2",
        ],
        cwd=ROOT,
        # Isolate Uvicorn from the parent's console Ctrl+C. The launcher owns
        # shutdown and forwards one deliberate interrupt after catching it.
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
    )
    try:
        wait_for_server(process)
        credentials_present = bool(
            os.getenv("FYERS_APP_ID", "").strip()
            and os.getenv("FYERS_APP_SECRET", "").strip()
        )
        # Start the existing OAuth flow automatically. FYERS still requires
        # the account holder to authenticate/approve in the browser; the app
        # never stores credentials in the browser or places broker orders.
        target = FYERS_LOGIN_URL if credentials_present else DASHBOARD_URL
        webbrowser.open(target)
        process.wait()
    except KeyboardInterrupt:
        # The server runs in its own Windows process group, so the console
        # interrupt reaches this launcher only. Windows disables CTRL+C for a
        # newly-created process group, so use CTRL+BREAK to reach Uvicorn's
        # normal signal handler and run FastAPI lifespan shutdown.
        if process.poll() is None:
            try:
                if os.name == "nt":
                    process.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    process.send_signal(signal.SIGINT)
            except (OSError, ProcessLookupError):
                pass
        try:
            process.wait(timeout=35)
        except subprocess.TimeoutExpired:
            print("Graceful shutdown exceeded 35 seconds; forcing server termination.")
            process.kill()
            process.wait(timeout=5)
    except Exception:
        if process.poll() is None:
            # Startup failures are exceptional; do not leave a child server behind.
            process.kill()
            process.wait(timeout=3)
        raise


if __name__ == "__main__":
    main()
