@echo off
REM PROD agent (the thing that runs the jobs). Run inside the RDP session that has the dev drive mapped.
REM Wraps start_prod_agent.cmd in the project root, which handles .env, TALKDISK_ROOT and update restarts.
call "%~dp0..\start_prod_agent.cmd" %*
exit /b %ERRORLEVEL%
