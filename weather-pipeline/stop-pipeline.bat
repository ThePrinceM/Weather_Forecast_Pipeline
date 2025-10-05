@echo off
echo ============================================
echo   Stopping Weather Data Pipeline (Windows)
echo ============================================

REM --- Stop Producer ---
taskkill /FI "WINDOWTITLE eq Producer" /T /F

REM --- Stop Consumer ---
taskkill /FI "WINDOWTITLE eq Consumer" /T /F

REM --- Stop Streams App ---
taskkill /FI "WINDOWTITLE eq Streams App" /T /F

REM --- Stop Kafka Broker ---
taskkill /FI "WINDOWTITLE eq Kafka Broker" /T /F

REM --- Stop MongoDB ---
taskkill /FI "WINDOWTITLE eq MongoDB" /T /F

echo ============================================
echo   All pipeline components stopped
echo ============================================
pause
