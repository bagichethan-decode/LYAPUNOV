@echo off
setlocal EnableExtensions
rem LYAPUNOV developer launcher. Prefer a built shaded jar of any version.

set "ROOT=%~dp0.."
set "JAR="

for %%F in ("%ROOT%\target\*-all.jar") do if not defined JAR set "JAR=%%~fF"

if not defined JAR (
    echo lyapunov: no shaded jar found. Run .\mvnw.cmd -DskipTests package 1>&2
    exit /b 1
)

where java >nul 2>nul
if errorlevel 1 (
    echo lyapunov: Java 21 or newer is required on PATH 1>&2
    exit /b 1
)

java %JAVA_OPTS% -jar "%JAR%" %*
exit /b %ERRORLEVEL%
