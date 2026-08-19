@echo off
setlocal EnableExtensions DisableDelayedExpansion

if /i not "%~1"=="run" (
    echo Usage: %~nx0 run 1>&2
    exit /b 2
)

rem Match the Scala version in build.sbt even if older stages still exist.
set "scalaVersion="
for /f "usebackq tokens=3,5" %%A in ("%~dp0build.sbt") do (
    if "%%~A"=="scalaVersion" set "scalaVersion=%%~B"
)
if not defined scalaVersion (
    echo Could not read scalaVersion from build.sbt. 1>&2
    exit /b 1
)

set "launcher=%~dp0target\out\jvm\scala-%scalaVersion%\poe2trade\universal\stage\bin\poe2trade.bat"
if not exist "%launcher%" (
    echo Staged launcher missing. Run sbt stage first. 1>&2
    exit /b 1
)

rem Expand the path locally, then restore the caller's environment for the app.
endlocal & call "%launcher%"
exit /b %errorlevel%
