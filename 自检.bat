@echo off
rem ============================================================
rem  Hanpi Live Queue - one click self check
rem  Phase 1: hostile input + 1000-user load (in-memory db, safe
rem           to run while streaming)
rem  Phase 2: full pytest suite (temporary dbs, do not run while
rem           streaming if you are not sure)
rem  Usage:  double click this file, or pass a flag such as --quick
rem ============================================================
setlocal
cd /d "%~dp0"

set "PY=%~dp0.venv\Scripts\python.exe"
if exist "%PY%" goto :run
set "PY=python"
where python >nul 2>nul
if errorlevel 1 (
    echo   ERROR: python not found.
    echo   Use the project .venv, or install Python 3.10+ first.
    pause
    exit /b 1
)

:run
echo ============================================================
echo   Hanpi Live Queue  -  self check
echo   python: %PY%
echo ============================================================
echo.
echo [1/2] hostile input + load test   (in-memory db, safe while streaming)
echo ------------------------------------------------------------
"%PY%" tests\test_hostile.py %*
set "RC1=%ERRORLEVEL%"
echo.
echo [2/2] full test suite
echo ------------------------------------------------------------
"%PY%" -m pytest tests -q
set "RC2=%ERRORLEVEL%"

set "RC=0"
if not "%RC1%"=="0" set "RC=1"
if not "%RC2%"=="0" set "RC=1"

echo.
echo ============================================================
if "%RC%"=="0" (
    echo   RESULT: ALL PASSED
) else (
    echo   RESULT: FAILED    phase1=%RC1%  phase2=%RC2%
)
echo ============================================================

if "%~1"=="" pause
exit /b %RC%
