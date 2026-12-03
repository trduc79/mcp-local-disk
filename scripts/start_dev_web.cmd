@echo off
REM DEV dashboard on http://127.0.0.1:8765 (next free port if taken); opens the browser. Add --no-open to skip.
setlocal
cd /d "%~dp0.."
if "%TALKDISK_ROOT%"=="" if exist ".env" for /f "usebackq tokens=1,* delims==" %%A in (`findstr /b /c:"TALKDISK_ROOT=" ".env"`) do set "TALKDISK_ROOT=%%B"
if "%TALKDISK_ROOT%"=="" set "TALKDISK_ROOT=C:\talkdisk"
set "OPEN=--open"
set "ARGS="
:loop
if "%~1"=="" goto go
if /i "%~1"=="--no-open" (set "OPEN=") else set "ARGS=%ARGS% %1"
shift
goto loop
:go
where uv >nul 2>nul && (uv run python src\talkdisk_web.py dev %OPEN% %ARGS%) || (
  if exist ".venv\Scripts\python.exe" (".venv\Scripts\python.exe" src\talkdisk_web.py dev %OPEN% %ARGS%) else (python src\talkdisk_web.py dev %OPEN% %ARGS%)
)
