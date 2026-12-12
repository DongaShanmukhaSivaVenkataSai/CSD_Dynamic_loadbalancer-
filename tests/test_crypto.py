from cryptography.fernet import Fernet

from crypto_utils import BAD_SIGNATURE, TAMPERED, UNKNOWN_SIGNER, VERIFIED, MessageCrypto, load_or_create_signing_key


def make_crypto(tmp_path, signer="backend-a", fernet_key=None):
    key = load_or_create_signing_key(tmp_path / f"{signer}.pem")
    return MessageCrypto(fernet_key or Fernet.generate_key().decode(), "hmac-secret", signer, key)


def row_from(record, db_id=1):
    return {"id": db_id, **record}


def test_roundtrip_verifies_and_hides_plaintext(tmp_path):
    crypto = make_crypto(tmp_path)
    crypto.set_public_keys({"backend-a": crypto.public_key_pem})
    record = crypto.protect("m1", "alice", "Alice", "2026-01-01T00:00:00Z", "hello world")
    assert "hello" not in record["ciphertext"]
    assert crypto.check(row_from(record)) == ("hello world", VERIFIED)


def test_other_backend_with_shared_keys_can_verify(tmp_path):
    shared = Fernet.generate_key().decode()
    a = make_crypto(tmp_path, "backend-a", shared)
    b = make_crypto(tmp_path, "backend-b", shared)
    b.set_public_keys({"backend-a": a.public_key_pem})
    record = a.protect("m1", "alice", "Alice", "2026-01-01T00:00:00Z", "hi")
    assert b.check(row_from(record)) == ("hi", VERIFIED)


def test_modified_row_is_detected(tmp_path):
    crypto = make_crypto(tmp_path)
    crypto.set_public_keys({"backend-a": crypto.public_key_pem})
    record = crypto.protect("m1", "alice", "Alice", "2026-01-01T00:00:00Z", "hi")
    for field, value in [("ciphertext", "garbage"), ("username", "mallory"), ("timestamp", "2030-01-01T00:00:00Z")]:
        assert crypto.check(row_from({**record, field: value}))[1] == TAMPERED


def test_signature_from_wrong_key_is_rejected(tmp_path):
    shared = Fernet.generate_key().decode()
    a = make_crypto(tmp_path, "backend-a", shared)
    impostor = make_crypto(tmp_path, "impostor", shared)
    a.set_public_keys({"backend-a": a.public_key_pem})
    record = impostor.protect("m1", "alice", "Alice", "t", "hi")
    record["signer"] = "backend-a"           # claims to come from backend-a ...
    record["hmac_digest"] = a._row_hmac(record)  # ... with a valid HMAC
    assert a.check(row_from(record))[1] == BAD_SIGNATURE


def test_unknown_signer(tmp_path):
    a = make_crypto(tmp_path, "backend-a")
    record = a.protect("m1", "alice", "Alice", "t", "hi")
    assert a.check(row_from(record)) == ("hi", UNKNOWN_SIGNER)


def test_field_boundaries_are_unambiguous(tmp_path):
    crypto = make_crypto(tmp_path)
    r1 = crypto.protect("m1", "a|b", "x", "t", "hi")
    r2 = {**r1, "username": "a", "display_name": "b|x"}
    assert crypto._row_hmac(r1) != crypto._row_hmac(r2)


def test_signing_key_is_private_and_reused(tmp_path):
    path = tmp_path / "k.pem"
    k1 = load_or_create_signing_key(path)
    assert (path.stat().st_mode & 0o777) == 0o600
    k2 = load_or_create_signing_key(path)
    assert k1.private_numbers() == k2.private_numbers()
