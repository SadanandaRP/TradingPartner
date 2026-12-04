import subprocess,sys,time,webbrowser
from pathlib import Path
root=Path(__file__).resolve().parent
p=subprocess.Popen([sys.executable,'-m','uvicorn','app:app','--host','127.0.0.1','--port','8501'],cwd=root)
try:
 time.sleep(2);webbrowser.open('http://127.0.0.1:8501');p.wait()
except KeyboardInterrupt:
 p.terminate();p.wait(timeout=5)
