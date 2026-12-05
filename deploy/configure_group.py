#!/usr/bin/env python3
"""Configure the digest for one WhatsApp group.

Usage:
  configure_group.py "<group-jid>@g.us" "<group name>"

Writes config.json and registers the scoped, offline digest MCP server in the
Hermes profile used by the digest (default: work).
"""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

BASE = Path(os.environ.get("WHATSAPP_DIGEST_HOME", "/home/ubuntu/whatsapp-digest"))
DB = BASE / "data" / "messages.db"
CONFIG = BASE / "config.json"
IMAGE = os.environ.get("WHATSAPP_DIGEST_IMAGE", "whatsapp-digest:latest")
HERMES_BIN = os.environ.get(
    "HERMES_BIN", "/home/ubuntu/.hermes/hermes-agent/venv/bin/hermes"
)
HERMES_PROFILE = os.environ.get("WHATSAPP_DIGEST_HERMES_PROFILE", "work")
MCP_NAME = "whatsapp_digest"


def register_mcp(jid: str) -> bool:
    hermes = shutil.which(HERMES_BIN) or HERMES_BIN
    if not Path(hermes).exists():
        print(f"hermes binary not found: {hermes}", file=sys.stderr)
        return False

    server_args = [
        "run", "--rm", "-i",
        "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges",
        "-v", f"{BASE}/data:/data",
        "-e", "MCP_WHATSAPP_STORE_DIR=/data",
        IMAGE, "digest-mcp", "--group", jid,
    ]
    cmd = [
        hermes, "-p", HERMES_PROFILE, "mcp", "add", MCP_NAME,
        "--command", "docker",
        "--connect-timeout", "30",
        "--args", *server_args,
    ]
    # `mcp add` asks to overwrite an existing entry and then to enable all tools.
    proc = subprocess.run(
        cmd, input="y\ny\n", text=True, capture_output=True, timeout=180
    )
    output = (proc.stdout or "") + (proc.stderr or "")
    if proc.returncode != 0 or "Saved" not in output:
        print(output.strip(), file=sys.stderr)
        print(
            f"could not register MCP server '{MCP_NAME}' in profile "
            f"'{HERMES_PROFILE}'; run manually: {' '.join(cmd)}",
            file=sys.stderr,
        )
        return False
    print(
        f"registered MCP server '{MCP_NAME}' in Hermes profile "
        f"'{HERMES_PROFILE}'"
    )
    return True


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    jid, name = sys.argv[1].strip(), sys.argv[2].strip()
    if not jid.endswith("@g.us"):
        print(f"not a group JID: {jid}", file=sys.stderr)
        return 2
    if not DB.exists():
        print(f"message database not found: {DB}; pair and sync first", file=sys.stderr)
        return 2

    db = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    row = db.execute("SELECT name FROM chats WHERE jid = ?", (jid,)).fetchone()
    if not row:
        print(f"group {jid} is not in the local store yet; wait for sync", file=sys.stderr)
        return 2
    stored_name = row[0] or name
    count = db.execute(
        "SELECT COUNT(*) FROM messages WHERE chat_jid = ? AND deleted = 0", (jid,)
    ).fetchone()[0]
    db.close()

    BASE.mkdir(parents=True, exist_ok=True)
    os.chmod(BASE, 0o700)
    CONFIG.write_text(json.dumps({
        "group_jid": jid,
        "group_name": name,
        "stored_name": stored_name,
    }, indent=2) + "\n")
    os.chmod(CONFIG, 0o600)

    if not register_mcp(jid):
        return 3

    print(f"configured group {jid} ({stored_name}), stored messages={count}")
    print("next: ./scripts/sync-up.sh && sudo systemctl enable --now whatsapp-digest.timer")
    return 0


if __name__ == "__main__":
    sys.exit(main())
