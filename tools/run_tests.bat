@echo off
pushd "%~dp0.."
echo Running unit tests...
uv run pytest tests/ -v
set "TESTRESULT=%ERRORLEVEL%"
popd
exit /b %TESTRESULT%
