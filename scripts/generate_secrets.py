#!/usr/bin/env python3
"""Creates the cluster's shared secrets in secrets/ (or $CHAT_SECRETS_DIR).

    python3 scripts/generate_secrets.py          # create missing secrets
    python3 scripts/generate_secrets.py --force  # replace all of them

Copy the resulting directory to every machine that runs a backend, the DB
service or the load balancer. Never commit it (it is in .gitignore).
"""

import argparse
import os
import secrets
import sys
from pathlib import Path

from cryptography.fernet import Fernet

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.secrets import secrets_dir  # noqa: E402


def _write_private(path: Path, value: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(value + "\n")


def generate(directory: Path, force: bool = False) -> list:
    directory.mkdir(parents=True, exist_ok=True)
    os.chmod(directory, 0o700)
    values = {
        "fernet.key": lambda: Fernet.generate_key().decode(),
        "hmac.key": lambda: secrets.token_hex(32),
        "service_token": lambda: secrets.token_urlsafe(32),
        "admin_token": lambda: secrets.token_urlsafe(32),
    }
    created = []
    for name, make in values.items():
        path = directory / name
        if path.exists() and not force:
            continue
        _write_private(path, make())
        created.append(name)
    return created


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dir", type=Path, default=secrets_dir(), help="output directory")
    parser.add_argument("--force", action="store_true", help="overwrite existing secrets")
    args = parser.parse_args()

    created = generate(args.dir, args.force)
    if created:
        print(f"Created {', '.join(created)} in {args.dir}")
    else:
        print(f"All secrets already exist in {args.dir} (use --force to replace them)")


if __name__ == "__main__":
    main()
