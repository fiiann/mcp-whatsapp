#!/usr/bin/env bash
# Start (or restart) the always-on WhatsApp sync collector. No ports published.
set -euo pipefail

BASE=/home/ubuntu/whatsapp-digest
docker rm -f whatsapp-sync >/dev/null 2>&1 || true
docker run -d \
  --name whatsapp-sync \
  --restart unless-stopped \
  --cap-drop ALL \
  --security-opt no-new-privileges \
  --log-opt max-size=10m \
  --log-opt max-file=3 \
  -v "$BASE/data:/data" \
  -e MCP_WHATSAPP_STORE_DIR=/data \
  -e MCP_WHATSAPP_READONLY=1 \
  -e MCP_WHATSAPP_QUIET=1 \
  -e MCP_WHATSAPP_MAX_SENDS_PER_MINUTE=-1 \
  whatsapp-digest:latest sync-daemon

sleep 2
docker ps --filter name=whatsapp-sync --format '{{.Names}}\t{{.Status}}'
