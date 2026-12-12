#!/usr/bin/env python3
"""
Encryption and tamper-detection demo.

  --inspect             show what is stored in SQLite (ciphertext only, no plaintext)
                        and ask a backend to re-verify every row (/api/verify)
  --tamper MSG_ID       overwrite that message's ciphertext directly in SQLite,
                        simulating an attacker with database access

    python3 scripts/tamper_test.py --db run/chat_service.db --backend http://127.0.0.1:6250 --inspect
    python3 scripts/tamper_test.py --db run/chat_service.db --tamper <msg-id>

Backends keep the copy they verified when the message arrived; /api/verify and
any newly started backend re-read the database and report the modified row.
"""

import argparse
import sqlite3
import sys
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.secrets import load_secret  # noqa: E402


def inspect(db_path, backend):
    with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT msg_id, username, signer, ciphertext, hmac_digest FROM messages ORDER BY id").fetchall()
    print(f"{len(rows)} stored message(s):")
    for r in rows[-10:]:
        print(f"  {r['msg_id']}  from {r['username']}  signed by {r['signer']}")
        print(f"     ciphertext: {r['ciphertext'][:60]}...")
        print(f"     hmac:       {r['hmac_digest'][:32]}...")

    report = requests.get(backend + "/api/verify", headers={"X-Admin-Token": load_secret("admin_token")}, timeout=30)
    report.raise_for_status()
    data = report.json()
    print(f"\nVerification by {backend}: {data['verified']}/{data['total']} verified")
    for key in ("tampered", "bad_signature", "unknown_signer"):
        if data[key]:
            print(f"  {key}: {data[key]}")


def tamper(db_path, msg_id):
    with sqlite3.connect(db_path) as conn:
        changed = conn.execute(
            "UPDATE messages SET ciphertext = ? WHERE msg_id = ?", ("TAMPERED_CIPHERTEXT", msg_id)
        ).rowcount
    if not changed:
        sys.exit(f"no message with msg_id {msg_id!r}")
    print(f"Overwrote the ciphertext of {msg_id}. Run --inspect to see it detected.")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default="run/chat_service.db")
    parser.add_argument("--backend", default="http://127.0.0.1:6250")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--inspect", action="store_true")
    group.add_argument("--tamper", metavar="MSG_ID")
    args = parser.parse_args()
    if args.tamper:
        tamper(args.db, args.tamper)
    else:
        inspect(args.db, args.backend.rstrip("/"))


if __name__ == "__main__":
    main()
