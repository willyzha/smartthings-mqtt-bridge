#!/usr/bin/env bash
set -e

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$DIR"

# Clean any stale browser profile locks
rm -f data/session/Singleton*

echo "=========================================================="
echo "  SmartThings Web Session Capturer (my.smartthings.com)"
echo "=========================================================="
echo "1. Opening Google Chrome on your display..."
echo "2. Sign in to your Samsung Account & complete 2FA."
echo "3. Once my.smartthings.com finishes loading your devices,"
echo "   this script saves data/storage_state.json automatically."
echo "=========================================================="
echo ""

python3 scripts/save_storage_state.py
