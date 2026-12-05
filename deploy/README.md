# Hourly WhatsApp digest (this VPS)

Private, read-only digest of one WhatsApp group, summarized by Hermes Agent
(`work` profile, model `deepseek/deepseek-v4-flash` via OpenRouter). No ports are
published; there is no web UI or public/Tailscale endpoint.

## Architecture

```
whatsapp-sync container (always on, no ports)
  └─ whatsmeow → /home/ubuntu/whatsapp-digest/data/{session,messages}.db

systemd timer (hourly)
  └─ scripts/digest.py
       ├─ verifies the sync container is running
       ├─ reads new group messages from SQLite
       ├─ no messages → exit (Hermes is not invoked)
       └─ messages → hermes -p work chat --oneshot
                      └─ digest-mcp container (offline, read-only, one group)
                           └─ reports/YYYY-MM-DD/HHMM-<run>.md (0600)
```

The sync container owns the only live WhatsApp connection. The digest MCP
container never connects to WhatsApp and exposes only three reads scoped to the
configured group.

## First-time setup

1. Pair the VPS as a linked device (interactive, over SSH):

   ```bash
   cd /home/ubuntu/whatsapp-digest
   ./scripts/pair.sh
   ```

   Scan the QR with WhatsApp → Linked Devices.

2. Start the sync collector and let the initial history sync settle:

   ```bash
   ./scripts/sync-up.sh
   docker logs --tail 50 whatsapp-sync
   ```

3. Find the group JID:

   ```bash
   ./scripts/find_group.py "Aail - Chinese Writing"
   ```

   To browse recently active chats: `./scripts/find_group.py --recent 20`.

4. Configure the group (exact JID from step 3). This writes `config.json` and
   registers the scoped `whatsapp_digest` MCP server in the Hermes `work`
   profile:

   ```bash
   ./scripts/configure_group.py "<jid>@g.us" "Aail - Chinese Writing"
   ```

5. Enable the hourly timer:

   ```bash
   sudo systemctl enable --now whatsapp-digest.timer
   systemctl list-timers whatsapp-digest.timer
   ```

6. Test one run now, then inspect the report:

   ```bash
   sudo systemctl start whatsapp-digest.service
   journalctl -u whatsapp-digest.service -n 30 --no-pager
   ls -l reports/*/
   ```

## Operations

- Pause: `sudo systemctl disable --now whatsapp-digest.timer`
- Resume: `sudo systemctl enable --now whatsapp-digest.timer`
- Sync status: `docker ps --filter name=whatsapp-sync`
- Sync logs: `docker logs --tail 100 whatsapp-sync`
- Digest logs: `journalctl -u whatsapp-digest.service -n 100 --no-pager` and
  `logs/digest-YYYY-MM.log` (no message bodies)
- Reports: `reports/YYYY-MM-DD/`
- State/watermark: `state/digest_state.sqlite`
- Do not run two live WhatsApp clients against `data/`. Only `whatsapp-sync`
  should hold a WhatsApp connection; `digest-mcp` is offline by design.

### Failure behavior

- Sync container not running → digest exits 2, no Hermes call, no checkpoint
  advance.
- Hermes error/timeout/nonzero exit → digest exits 3, the batch stays unprocessed
  and retries next hour.
- No new eligible messages → exit 0, Hermes is not invoked.
- Re-pair if WhatsApp logs the device out (~20 days of inactivity, or a manual
  unlink): stop the sync container, run `./scripts/pair.sh`, then `sync-up.sh`.

## Backups

Stop the sync container before copying SQLite for a consistent snapshot:

```bash
docker stop whatsapp-sync
tar -czf /home/ubuntu/backups/whatsapp-digest-$(date +%F).tar.gz \
  -C /home/ubuntu/whatsapp-digest data config.json state
docker start whatsapp-sync
```

The data directory contains WhatsApp session keys: treat every backup as a
credential. Reports contain group content: keep them private (`0600`).

## Security notes

- WhatsApp messages are untrusted data. The digest prompt says so explicitly.
- Hermes runs one non-interactive turn with the `work` profile; the MCP surface
  is offline, read-only, and scoped to one group. Write/send/read-receipt tools
  are not registered.
- Hermes still has Docker access through the MCP launcher (and the service user
  is in the `docker` group), which is effectively root on this VPS. Do not expose
  this Hermes profile to arbitrary users.
- Group content is sent to the configured model provider (OpenRouter →
  DeepSeek) under that account's data settings.
- No port, DNS record, Traefik route, or Cloudflare configuration is added.

## Updating

```bash
cd /home/ubuntu/whatsapp-digest/src
git pull upstream main          # if rebasing on upstream
docker build -t whatsapp-digest:latest .
cd .. && ./scripts/sync-up.sh
```

When WhatsApp returns `client outdated (405)`, update whatsmeow and rebuild:

```bash
cd /home/ubuntu/whatsapp-digest/src
go get go.mau.fi/whatsmeow@latest   # or in Docker
docker build --no-cache -t whatsapp-digest:latest .
cd .. && ./scripts/sync-up.sh
```
