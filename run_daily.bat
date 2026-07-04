@echo off
rem Daily scheduled run for Windows Task Scheduler (unattended). No log file.
cd /d "%~dp0"

set "PYEXE=.venv\Scripts\python.exe"
if not exist "%PYEXE%" set "PYEXE=..\backtest\.venv\Scripts\python.exe"
if not exist "%PYEXE%" exit /b 1

"%PYEXE%" run_daily.py >nul 2>&1
