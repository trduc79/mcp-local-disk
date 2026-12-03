@echo off
REM DEV MCP server (stdio) + kv/reply responder, for a Windows DEV. Normally your MCP client launches it.
REM TALKDISK_ROOT: environment variable > TALKDISK_ROOT in .env > C:\talkdisk
setlocal
cd /d "%~dp0.."
if "%TALKDISK_ROOT%"=="" if exist ".env" for /f "usebackq tokens=1,* delims==" %%A in (`findstr /b /c:"TALKDISK_ROOT=" ".env"`) do set "TALKDISK_ROOT=%%B"
if "%TALKDISK_ROOT%"=="" set "TALKDISK_ROOT=C:\talkdisk"
where uv >nul 2>nul && (uv run python src\mcp_server.py %*) || (
  if exist ".venv\Scripts\python.exe" (".venv\Scripts\python.exe" src\mcp_server.py %*) else (python src\mcp_server.py %*)
)
