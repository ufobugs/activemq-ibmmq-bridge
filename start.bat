@echo off
setlocal

rem Set this to the JDK installation directory when needed.
rem set "JAVA_HOME=C:\Java\jdk-21"

if not "%~2"=="" (
    >&2 echo Usage: start.bat [bridge.properties]
    exit /b 2
)

set "BRIDGE_CONFIG=%~1"
if not defined BRIDGE_CONFIG set "BRIDGE_CONFIG=%~dp0bridge.properties"
set "BRIDGE_JAVA=java.exe"
if defined JAVA_HOME set "BRIDGE_JAVA=%JAVA_HOME%\bin\java.exe"

"%BRIDGE_JAVA%" -jar "%~dp0target\mq-bridge.jar" "%BRIDGE_CONFIG%"
exit /b %ERRORLEVEL%
