@echo off
rem Doble clic para lanzar pc2_arranque.ps1 (salta la politica de ejecucion de PowerShell solo para este script)
cd /d "%~dp0.."
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0pc2_arranque.ps1" %*
if errorlevel 1 pause
