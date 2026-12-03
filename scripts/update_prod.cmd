@echo off
REM Run on DEV (Windows): build + sign a code package and queue agent.update; PROD verifies, deploys and restarts.
REM Extra args pass through, e.g. --force  or  --note "why". Needs TALKDISK_UPDATE_KEY in .env (same as PROD).
setlocal
cd /d "%~dp0.."
if "%TALKDISK_ROOT%"=="" if exist ".env" for /f "usebackq tokens=1,* delims==" %%A in (`findstr /b /c:"TALKDISK_ROOT=" ".env"`) do set "TALKDISK_ROOT=%%B"
if "%TALKDISK_ROOT%"=="" set "TALKDISK_ROOT=C:\talkdisk"
where uv >nul 2>nul && (uv run python src\dev_client.py update %* && uv run python src\dev_client.py status) || (
  if exist ".venv\Scripts\python.exe" (".venv\Scripts\python.exe" src\dev_client.py update %*) else (python src\dev_client.py update %*)
)
