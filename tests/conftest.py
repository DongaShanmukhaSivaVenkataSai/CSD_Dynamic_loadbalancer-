import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
for sub in ("", "scripts", "server", "loadbalancer"):
    sys.path.insert(0, str(REPO_ROOT / sub))

from generate_secrets import generate  # noqa: E402


@pytest.fixture(scope="session", autouse=True)
def secrets_dir(tmp_path_factory):
    """Fresh secrets for the whole test run; subprocesses inherit CHAT_SECRETS_DIR."""
    directory = tmp_path_factory.mktemp("secrets")
    generate(directory)
    os.environ["CHAT_SECRETS_DIR"] = str(directory)
    return directory
