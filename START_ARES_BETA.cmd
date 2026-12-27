@echo off
setlocal
cd /d "%~dp0"
set "ARES_PUBLIC_ORIGIN="
if exist "%USERPROFILE%\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe" (
 "%USERPROFILE%\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe" -B ares_beta.py %*
) else (
 py -3 -B ares_beta.py %*
)
pause

