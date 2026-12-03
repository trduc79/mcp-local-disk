@echo off
REM Start the talkdisk PROD agent.
REM Run this INSIDE the RDP session that has the dev drive mapped (\\tsclient\Z):
REM \\tsclient only exists in that session, so this cannot run as a Windows service.
REM Extra arguments are passed through, e.g.:  start_prod_agent.cmd --allow "sql.*,file.*"
setlocal
cd /d "%~dp0"
if not exist ".env" (
  echo [talkdisk] .env not found next to src\prod_agent.py, in the project folder: copy .env.example to .env and fill it in.
  exit /b 1
)
REM Shared folder: environment variable > TALKDISK_ROOT in .env > RDP default.
if "%TALKDISK_ROOT%"=="" for /f "usebackq tokens=1,* delims==" %%A in (`findstr /b /c:"TALKDISK_ROOT=" ".env"`) do set "TALKDISK_ROOT=%%B"
if "%TALKDISK_ROOT%"=="" set "TALKDISK_ROOT=\\tsclient\Z\talkdisk"
if not exist "%TALKDISK_ROOT%\" mkdir "%TALKDISK_ROOT%" 2>nul
if not exist "%TALKDISK_ROOT%\" (
  echo [talkdisk] %TALKDISK_ROOT% is not reachable. If you use RDP, is drive Z redirected? Otherwise set TALKDISK_ROOT in .env.
  exit /b 1
)
REM Python: the uv environment (created by `uv sync`) when there is one, else python on PATH.
set "PY=python"
if exist ".venv\Scripts\python.exe" set "PY=.venv\Scripts\python.exe"
echo [talkdisk] agent starting, shared folder %TALKDISK_ROOT%
:run
REM Approval is asked on DEV by the Claude Code permission prompt (.claude/settings.json), not on prod.
REM Pass "--approval manual" after this line's arguments to bring back the prod-side gate.
"%PY%" src\prod_agent.py --root "%TALKDISK_ROOT%" --approval off %*
set "RC=%ERRORLEVEL%"
REM Exit code 75 = the agent deployed a signed update (agent.update) and asks to be started again.
REM Keep this loop small and stable: cmd.exe reads a running .cmd file as it goes, so this launcher is
REM NOT part of the update package. Change it by hand, with the agent stopped.
if "%RC%"=="75" (
  echo [talkdisk] update deployed, restarting the agent
  if exist ".venv\Scripts\python.exe" set "PY=.venv\Scripts\python.exe"
  timeout /t 2 /nobreak >nul
  goto run
)
exit /b %RC%
