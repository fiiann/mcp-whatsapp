#!/usr/bin/env bash
# Pair this VPS as a WhatsApp linked device. Run interactively over SSH:
#   cd /home/ubuntu/whatsapp-digest && ./scripts/pair.sh
# Then scan the NEWEST QR in WhatsApp > Linked Devices.
# If the QR keeps failing, use: ./scripts/pair-phone.sh +<country-code><number>
set -euo pipefail

BASE=/home/ubuntu/whatsapp-digest
mkdir -p "$BASE/logs"
chmod 700 "$BASE/logs"
LOG="$BASE/logs/pair-$(date +%Y%m%d-%H%M%S).log"
echo "pairing log: $LOG"

docker run --rm -it \
  -v "$BASE/data:/data" \
  -e MCP_WHATSAPP_STORE_DIR=/data \
  -e MCP_WHATSAPP_DEBUG=1 \
  whatsapp-digest:latest pair 2>&1 | tee -a "$LOG"
