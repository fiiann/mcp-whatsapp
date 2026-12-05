#!/usr/bin/env bash
# Pair using a phone-number pairing code instead of a QR image.
# Usage:
#   ./scripts/pair-phone.sh +62812xxxxxxx
# Then on the phone: WhatsApp > Linked Devices > Link a Device >
#   "Link with phone number instead" and enter the code printed here.
set -euo pipefail

BASE=/home/ubuntu/whatsapp-digest
PHONE="${1:-}"
if [ -z "$PHONE" ]; then
  echo "usage: $0 +<country-code><number>" >&2
  exit 2
fi

mkdir -p "$BASE/logs"
chmod 700 "$BASE/logs"
LOG="$BASE/logs/pair-$(date +%Y%m%d-%H%M%S).log"
echo "pairing log: $LOG"

# Keep the code/QR visible and capture every event for later diagnosis.
docker run --rm -it \
  -v "$BASE/data:/data" \
  -e MCP_WHATSAPP_STORE_DIR=/data \
  whatsapp-digest:latest pair --phone "$PHONE" 2>&1 | tee -a "$LOG"
