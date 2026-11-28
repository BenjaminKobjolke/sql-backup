@echo off
uv run sqlbackup %*
exit /b %ERRORLEVEL%
