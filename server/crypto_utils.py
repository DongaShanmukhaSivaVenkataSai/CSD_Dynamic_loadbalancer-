"""
Message protection used by the chat backends.

* Fernet (AES-128-CBC + HMAC-SHA256) encrypts message text at rest.
  All backends share one key, so any backend can read any message.
* An HMAC-SHA256 over every stored field detects rows that were modified
  directly in the database (tamper detection).
* Each backend signs the messages it accepts with its own RSA-2048 key.
  Only the public key is registered with the DB service; the private key never
  leaves the backend. Verification shows which server accepted a message and
  that nobody altered it afterwards.

Fields are combined with JSON encoding, not by joining strings, so that
("a|b", "c") and ("a", "b|c") can never produce the same signed bytes.
"""

import base64
import hashlib
import hmac
import json
import os
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

VERIFIED = "verified"
TAMPERED = "tampered"            # HMAC mismatch or undecryptable ciphertext
BAD_SIGNATURE = "bad_signature"  # HMAC fine but the RSA signature does not match
UNKNOWN_SIGNER = "unknown_signer"


def _canonical(*fields) -> bytes:
    return json.dumps(list(fields), ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def load_or_create_signing_key(path: Path):
    """Loads this backend's RSA private key, creating it (mode 0600) on first start."""
    path = Path(path)
    if path.exists():
        return serialization.load_pem_private_key(path.read_bytes(), password=None)

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(pem)
    return key


def public_pem(private_key) -> str:
    return private_key.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("ascii")


class MessageCrypto:
    def __init__(self, fernet_key: str, hmac_key: str, signer_id: str, private_key):
        self._fernet = Fernet(fernet_key.encode() if isinstance(fernet_key, str) else fernet_key)
        self._hmac_key = hmac_key.encode() if isinstance(hmac_key, str) else hmac_key
        self.signer_id = signer_id
        self._private_key = private_key
        self.public_key_pem = public_pem(private_key)
        self._public_keys = {}  # signer_id -> loaded public key object

    # ---- protecting a new message ----

    def protect(self, msg_id: str, username: str, display_name: str, timestamp: str, text: str) -> dict:
        ciphertext = self._fernet.encrypt(text.encode("utf-8")).decode("ascii")
        signature = base64.b64encode(
            self._private_key.sign(
                _canonical(msg_id, username, display_name, timestamp, text),
                padding.PKCS1v15(),
                hashes.SHA256(),
            )
        ).decode("ascii")
        record = {
            "msg_id": msg_id,
            "username": username,
            "display_name": display_name,
            "timestamp": timestamp,
            "ciphertext": ciphertext,
            "signature": signature,
            "signer": self.signer_id,
        }
        record["hmac_digest"] = self._row_hmac(record)
        return record

    # ---- checking a stored row ----

    def _row_hmac(self, row: dict) -> str:
        payload = _canonical(
            row["msg_id"], row["username"], row["display_name"], row["timestamp"],
            row["signer"], row["ciphertext"], row["signature"],
        )
        return hmac.new(self._hmac_key, payload, hashlib.sha256).hexdigest()

    def set_public_keys(self, pems: dict) -> None:
        for signer_id, pem in pems.items():
            if signer_id not in self._public_keys:
                self._public_keys[signer_id] = serialization.load_pem_public_key(pem.encode("ascii"))

    def knows_signer(self, signer_id: str) -> bool:
        return signer_id in self._public_keys

    def check(self, row: dict):
        """Returns (plaintext or None, status) for a row read from the DB service."""
        if not hmac.compare_digest(self._row_hmac(row), row.get("hmac_digest", "")):
            return None, TAMPERED
        try:
            text = self._fernet.decrypt(row["ciphertext"].encode("ascii")).decode("utf-8")
        except (InvalidToken, ValueError):
            return None, TAMPERED

        public_key = self._public_keys.get(row["signer"])
        if public_key is None:
            return text, UNKNOWN_SIGNER
        try:
            public_key.verify(
                base64.b64decode(row["signature"]),
                _canonical(row["msg_id"], row["username"], row["display_name"], row["timestamp"], text),
                padding.PKCS1v15(),
                hashes.SHA256(),
            )
        except (InvalidSignature, ValueError):
            return text, BAD_SIGNATURE
        return text, VERIFIED
