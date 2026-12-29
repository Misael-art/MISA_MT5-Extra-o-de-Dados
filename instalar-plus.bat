@echo off
setlocal
cd /d "%~dp0"
call install.bat -Plus -Yes
exit /b %ERRORLEVEL%
