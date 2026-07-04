@echo off
cd /d "%~dp0"

rem Prefer local .venv; otherwise reuse sibling backtest project's .venv (has all deps)
set "PYEXE=.venv\Scripts\python.exe"
if not exist "%PYEXE%" set "PYEXE=..\backtest\.venv\Scripts\python.exe"
if not exist "%PYEXE%" (
  echo [ERROR] Python venv not found.
  echo Create one and install deps:
  echo     python -m venv .venv
  echo     .venv\Scripts\pip install -r requirements.txt
  pause
  exit /b 1
)

"%PYEXE%" src\app.py
pause
