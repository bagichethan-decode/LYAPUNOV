@echo off
setlocal

for %%I in ("%~dp0..") do set "ROOT=%%~fI"

set "JAR=%ROOT%\target\lyapunov-0.1.0-SNAPSHOT-all.jar"

if not exist "%JAR%" (
    echo LYAPUNOV executable JAR not found:
    echo %JAR%
    echo.
    echo Build it using:
    echo mvnw.cmd clean package
    exit /b 1
)

where java >nul 2>nul
if errorlevel 1 (
    echo Java was not found on PATH.
    exit /b 1
)

java -jar "%JAR%" %*
exit /b %ERRORLEVEL%