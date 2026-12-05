#!/usr/bin/env python3
"""Configure the digest for one WhatsApp group.

Usage:
  configure_group.py "<group-jid>@g.us" "<group name>"

Writes config.json and the project-scoped Codex MCP config, and trusts this
project in ~/.codex/config.toml (backing it up once).
"""

import json
import os
import sqlite3
import sys
from pathlib import Path

BASE = Path("/home/ubuntu/whatsapp-digest")
DB = BASE / "data" / "messages.db"
CONFIG = BASE / "config.json"
CODEX_DIR = BASE / ".codex"
CODEX_PROJECT_CONFIG = CODEX_DIR / "config.toml"
CODEX_HOME_CONFIG = Path.home() / ".codex" / "config.toml"
IMAGE = "whatsapp-digest:latest"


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

    CODEX_DIR.mkdir(parents=True, exist_ok=True)
    os.chmod(CODEX_DIR, 0o700)
    CODEX_PROJECT_CONFIG.write_text(f"""[mcp_servers.whatsapp_digest]
command = "docker"
args = [
  "run", "--rm", "-i",
  "--cap-drop", "ALL",
  "--security-opt", "no-new-privileges",
  "-v", "{BASE}/data:/data",
  "-e", "MCP_WHATSAPP_STORE_DIR=/data",
  "{IMAGE}", "digest-mcp", "--group", "{jid}",
]
startup_timeout_sec = 30
tool_timeout_sec = 60
enabled_tools = ["list_group_messages", "get_group_metadata", "get_message_context"]
default_tools_approval_mode = "approve"
""")
    os.chmod(CODEX_PROJECT_CONFIG, 0o600)

    trust_block = f'[projects."{BASE}"]\ntrust_level = "trusted"\n'
    text = CODEX_HOME_CONFIG.read_text() if CODEX_HOME_CONFIG.exists() else ""
    if f'[projects."{BASE}"]' not in text:
        backup = CODEX_HOME_CONFIG.with_suffix(".toml.bak-whatsapp")
        if not backup.exists():
            backup.write_text(text)
            os.chmod(backup, 0o600)
        with CODEX_HOME_CONFIG.open("a") as fh:
            fh.write("\n" + trust_block)
        os.chmod(CODEX_HOME_CONFIG, 0o600)
        print(f"trusted project in {CODEX_HOME_CONFIG}")

    print(f"configured group {jid} ({stored_name}), stored messages={count}")
    print("next: ./scripts/sync-up.sh && sudo systemctl enable --now whatsapp-digest.timer")
    return 0


if __name__ == "__main__":
    sys.exit(main())
