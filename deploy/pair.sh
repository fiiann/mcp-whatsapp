#!/usr/bin/env bash
# Pair this VPS as a WhatsApp linked device. Run interactively over SSH:
#   cd /home/ubuntu/whatsapp-digest && ./scripts/pair.sh
# Then scan the QR in WhatsApp > Linked Devices.
set -euo pipefail

BASE=/home/ubuntu/whatsapp-digest
docker run --rm -it \
  -v "$BASE/data:/data" \
  -e MCP_WHATSAPP_STORE_DIR=/data \
  whatsapp-digest:latest pair
