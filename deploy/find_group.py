#!/usr/bin/env python3
"""Find a WhatsApp group's JID in the local store.

Usage:
  find_group.py "Aail - Chinese Writing"
  find_group.py --recent 20
"""

import sqlite3
import sys
from pathlib import Path

DB = Path("/home/ubuntu/whatsapp-digest/data/messages.db")


def main() -> int:
    if not DB.exists():
        print(f"message database not found: {DB}", file=sys.stderr)
        return 2
    db = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    if len(sys.argv) >= 3 and sys.argv[1] == "--recent":
        limit = int(sys.argv[2])
        rows = db.execute(
            """SELECT c.jid, c.name, c.last_message_time, COUNT(m.id)
               FROM chats c LEFT JOIN messages m ON m.chat_jid = c.jid
               GROUP BY c.jid ORDER BY c.last_message_time DESC LIMIT ?""",
            (limit,),
        ).fetchall()
    else:
        if len(sys.argv) < 2:
            print(__doc__, file=sys.stderr)
            return 2
        rows = db.execute(
            """SELECT c.jid, c.name, c.last_message_time, COUNT(m.id)
               FROM chats c LEFT JOIN messages m ON m.chat_jid = c.jid
               WHERE c.name LIKE ? OR c.jid LIKE ?
               GROUP BY c.jid ORDER BY c.last_message_time DESC""",
            (f"%{sys.argv[1]}%", f"%{sys.argv[1]}%"),
        ).fetchall()
    if not rows:
        print("no matching chats")
        return 1
    for jid, name, last_ts, count in rows:
        print(f"{jid}\t{name}\tmessages={count}\tlast={last_ts}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
