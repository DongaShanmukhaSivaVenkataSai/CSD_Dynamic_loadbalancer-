"""Loads shared secrets from environment variables or the secrets/ directory.

Nothing secret lives in the source code. Run `python3 scripts/generate_secrets.py`
once, then copy the secrets/ directory to every machine of the cluster
(or set the environment variables below instead).
"""

import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

# secret file name -> environment variable that overrides it
SECRET_ENV_VARS = {
    "fernet.key": "CHAT_FERNET_KEY",        # message encryption (shared by all backends)
    "hmac.key": "CHAT_HMAC_KEY",            # database tamper detection (shared by all backends)
    "service_token": "CHAT_SERVICE_TOKEN",  # backends -> DB service authentication
    "admin_token": "CHAT_ADMIN_TOKEN",      # required for /reset-state and /api/verify
}


class MissingSecret(RuntimeError):
    pass


def secrets_dir() -> Path:
    return Path(os.environ.get("CHAT_SECRETS_DIR", REPO_ROOT / "secrets"))


def load_secret(name: str, required: bool = True):
    env_var = SECRET_ENV_VARS.get(name)
    if env_var and os.environ.get(env_var):
        return os.environ[env_var].strip()

    path = secrets_dir() / name
    if path.exists():
        return path.read_text().strip()

    if required:
        raise MissingSecret(
            f"secret '{name}' not found: set ${env_var} or run "
            f"'python3 scripts/generate_secrets.py' (looked in {secrets_dir()})"
        )
    return None
