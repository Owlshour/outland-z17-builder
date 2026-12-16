@echo off
setlocal EnableExtensions
title Outland Maps Final-5 Ultra-HD (z17) Download Tracker

set "ROOT=%~dp0"
if "%ROOT:~-1%"=="\" set "ROOT=%ROOT:~0,-1%"
set "URL=http://127.0.0.1:8788"
set "WATCHDOG=%ROOT%\dashboard\watchdog.py"

set "PYEXE="
where python >nul 2>nul && for /f "delims=" %%P in ('where python') do if not defined PYEXE set "PYEXE=%%P"
if not defined PYEXE if exist "C:\Python313\python.exe" set "PYEXE=C:\Python313\python.exe"
if not defined PYEXE (
  echo [ERROR] Python 3 not found in PATH.
  pause
  exit /b 1
)

if /I "%~1"=="--status" (
  "%PYEXE%" "%WATCHDOG%" --status
  exit /b %ERRORLEVEL%
)
if /I "%~1"=="--stop" (
  "%PYEXE%" "%WATCHDOG%" --stop
  exit /b %ERRORLEVEL%
)

"%PYEXE%" "%WATCHDOG%" --daemon >nul 2>nul
if errorlevel 1 (
  echo [WARN] Tracker server took longer than expected to start; retrying...
  timeout /t 2 /nobreak >nul
)

if /I "%~1"=="--no-window" exit /b 0

set "BROWSER="
if exist "%ProgramFiles(x86)%\Microsoft\Edge\Application\msedge.exe" (
  set "BROWSER=%ProgramFiles(x86)%\Microsoft\Edge\Application\msedge.exe"
) else if exist "%ProgramFiles%\Microsoft\Edge\Application\msedge.exe" (
  set "BROWSER=%ProgramFiles%\Microsoft\Edge\Application\msedge.exe"
) else if exist "%ProgramFiles%\Google\Chrome\Application\chrome.exe" (
  set "BROWSER=%ProgramFiles%\Google\Chrome\Application\chrome.exe"
) else if exist "%ProgramFiles(x86)%\Google\Chrome\Application\chrome.exe" (
  set "BROWSER=%ProgramFiles(x86)%\Google\Chrome\Application\chrome.exe"
) else if exist "%LocalAppData%\Google\Chrome\Application\chrome.exe" (
  set "BROWSER=%LocalAppData%\Google\Chrome\Application\chrome.exe"
)

if defined BROWSER (
  start "" "%BROWSER%" --app=%URL% --window-size=1520,960
) else (
  start "" "%URL%"
)

endlocal
exit /b 0
