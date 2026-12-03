@echo off
REM Start the talkdisk PROD agent.
REM Run this INSIDE the RDP session that has the dev drive mapped (\\tsclient\Z):
REM \\tsclient only exists in that session, so this cannot run as a Windows service.
REM Extra arguments are passed through, e.g.:  start_prod_agent.cmd --allow "sql.*,file.*"
setlocal
cd /d "%~dp0"
if not exist ".env" (
  echo [talkdisk] .env not found next to prod_agent.py - copy .env.example to .env and fill it in.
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
echo [talkdisk] agent starting, shared folder %TALKDISK_ROOT%
python prod_agent.py --root "%TALKDISK_ROOT%" %*
