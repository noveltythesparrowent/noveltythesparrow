@echo off
rem Novelty The Sparrow till launcher (Windows)
rem Opens Chrome with --kiosk-printing so receipts print straight to the
rem default printer with no print dialog. Uses its own Chrome profile so
rem the flag is always active, even if other Chrome windows are open.
set "CHROME=C:\Program Files\Google\Chrome\Application\chrome.exe"
if not exist "%CHROME%" set "CHROME=C:\Program Files (x86)\Google\Chrome\Application\chrome.exe"
if not exist "%CHROME%" set "CHROME=%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"
if not exist "%CHROME%" (
    echo Chrome not found. Install Chrome or edit this file with the correct path.
    pause
    exit /b 1
)
start "" "%CHROME%" --kiosk-printing --user-data-dir="%LOCALAPPDATA%\NoveltyTillProfile" "https://novelty.ftprint.app/pos"
