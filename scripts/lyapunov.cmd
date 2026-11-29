@echo off
setlocal
set "ROOT=%~dp0.."
set "JAR="

for %%F in ("%ROOT%\target\*-all.jar") do (
    if exist "%%~fF" set "JAR=%%~fF"
)

if not defined JAR (
    echo LYAPUNOV executable JAR not found.
    echo Run mvnw.cmd clean package from the project directory.
    exit /b 1
)

where java >nul 2>nul
if errorlevel 1 (
    echo Java was not found. Install a JDK and configure PATH.
    exit /b 1
)

java -jar "%JAR%" %*
exit /b %ERRORLEVEL%