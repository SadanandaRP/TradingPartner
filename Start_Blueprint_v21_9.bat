@echo off
setlocal
cd /d "%~dp0"

if not exist ".venv\Scripts\python.exe" (
    py -3.11 -m venv .venv
    if errorlevel 1 exit /b %errorlevel%
)

call ".venv\Scripts\activate.bat"
python -m pip install -r requirements.txt
if errorlevel 1 exit /b %errorlevel%

rem Keep one canonical server startup and shutdown implementation.
python launch_pc_app.py
exit /b %errorlevel%
