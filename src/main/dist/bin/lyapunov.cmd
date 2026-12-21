@echo off
setlocal EnableExtensions
rem LYAPUNOV cross-platform launcher (Windows cmd / PowerShell).

set "SCRIPT_DIR=%~dp0"
set "DIST_DIR=%SCRIPT_DIR%.."
set "JAR="

for %%F in ("%DIST_DIR%\lib\*-all.jar") do if not defined JAR set "JAR=%%~fF"

if not defined JAR (
    for %%F in ("%DIST_DIR%\..\target\*-all.jar") do if not defined JAR set "JAR=%%~fF"
)

if not defined JAR (
    echo lyapunov: no shaded jar found. Build with .\mvnw.cmd -DskipTests package 1>&2
    exit /b 1
)

where java >nul 2>nul
if errorlevel 1 (
    echo lyapunov: Java 21 or newer is required on PATH 1>&2
    exit /b 1
)

java %JAVA_OPTS% -jar "%JAR%" %*
exit /b %ERRORLEVEL%
