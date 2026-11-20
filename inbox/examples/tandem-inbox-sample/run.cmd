@echo off
:: Runs the Tandem Inbox sample application (requires Docker).
::
:: Usage (from any directory):
::   examples\tandem-inbox-sample\run.cmd
::   run.cmd           (when inside examples\tandem-inbox-sample\)
::
:: The script navigates to the project root automatically so that Gradle can find
:: the build regardless of where you call it from.

setlocal
:: The project root is the nearest directory above this script that holds settings.gradle.kts.
for %%I in ("%~dp0.") do set "ROOT=%%~fI"
:find_root
if exist "%ROOT%\settings.gradle.kts" goto found_root
for %%I in ("%ROOT%\..") do set "PARENT=%%~fI"
if "%PARENT%"=="%ROOT%" (
    echo Cannot find settings.gradle.kts above this script 1>&2
    exit /b 1
)
set "ROOT=%PARENT%"
goto find_root
:found_root
cd /d "%ROOT%"

call gradlew.bat :tandem-inbox-sample:run --console=plain
