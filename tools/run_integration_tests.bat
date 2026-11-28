@echo off
pushd "%~dp0.."
echo Running MySQL/MariaDB integration tests...
uv run pytest tests/integration -m integration -v
set "TESTRESULT=%ERRORLEVEL%"
popd
exit /b %TESTRESULT%
