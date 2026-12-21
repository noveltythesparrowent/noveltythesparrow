#!/bin/bash
# Novelty The Sparrow till launcher (macOS)
# Opens Chrome with --kiosk-printing so receipts print straight to the
# default printer with no print dialog. Uses its own Chrome profile so
# the flag is always active.
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
if [ ! -x "$CHROME" ]; then
    echo "Chrome not found. Install Chrome or edit this file with the correct path."
    read -r
    exit 1
fi
open -na "Google Chrome" --args --kiosk-printing --user-data-dir="$HOME/Library/Application Support/NoveltyTillProfile" "https://novelty.ftprint.app/pos"
