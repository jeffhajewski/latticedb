"""Tests for encrypted-at-rest database vaults (EncryptedVfs / XChaCha20-Poly1305)."""

from pathlib import Path

import pytest

from latticedb import (
    Database,
    LatticeCorruptionError,
    LatticeUnsupportedError,
    library_available,
)
from latticedb._bindings import get_lib

pytestmark = pytest.mark.skipif(
    not library_available(),
    reason="Native library not found - build with 'zig build' first",
)


def _require_encrypted() -> None:
    if not getattr(get_lib(), "_has_lattice_open_encrypted", False):
        pytest.skip("native library has no lattice_open_encrypted")


class TestEncryptedVaults:
    def test_encrypted_roundtrip_backup_and_no_plaintext_on_disk(self, tmp_path: Path) -> None:
        _require_encrypted()
        db_path = tmp_path / "vault.ltdb"
        backup_path = tmp_path / "vault_backup.ltdb"
        key = "python-xchacha20-poly1305-passphrase"
        secret_payload = "PY_TOP_SECRET_PAYLOAD_4481"

        with Database(db_path, create=True, encryption_key=key) as db:
            with db.write() as txn:
                node = txn.create_node(
                    labels=["SecretNote"],
                    properties={"body": secret_payload},
                )
                node_id = node.id
                txn.commit()
            db.backup(backup_path)

        raw = db_path.read_bytes()
        assert raw[:4] == b"LENC"
        assert b"LTDB" not in raw
        assert secret_payload.encode("utf-8") not in raw

        raw_backup = backup_path.read_bytes()
        assert raw_backup[:4] == b"LENC"
        assert raw_backup[8:24] != raw[8:24]
        assert b"LTDB" not in raw_backup
        assert secret_payload.encode("utf-8") not in raw_backup

        # Reopen both primary and backup with the right key
        for target in (db_path, backup_path):
            with Database(target, encryption_key=key) as db:
                rows = db.query("MATCH (n:SecretNote) RETURN id(n) AS id, n.body AS body").fetchall()
                assert len(rows) == 1
                assert rows[0]["id"] == node_id
                assert rows[0]["body"] == secret_payload

    def test_missing_or_wrong_key_raises_corruption_error(self, tmp_path: Path) -> None:
        _require_encrypted()
        db_path = tmp_path / "locked.ltdb"

        with Database(db_path, create=True, encryption_key="correct-vault-key") as db:
            with db.write() as txn:
                txn.create_node(labels=["Item"], properties={"secret": "classified"})
                txn.commit()

        with pytest.raises(LatticeCorruptionError):
            Database(db_path).open()

        with pytest.raises(LatticeCorruptionError):
            Database(db_path, encryption_key="wrong-vault-key").open()

    def test_env_var_encryption_key_works_transparently(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _require_encrypted()
        db_path = tmp_path / "env_vault.ltdb"
        monkeypatch.setenv("LATTICE_ENCRYPTION_KEY", "env-shared-vault-key")

        with Database(db_path, create=True) as db:
            with db.write() as txn:
                txn.create_node(labels=["EnvSecret"], properties={"token": "ENV_SECRET_9912"})
                txn.commit()

        raw = db_path.read_bytes()
        assert raw[:4] == b"LENC"
        assert b"ENV_SECRET_9912" not in raw

        monkeypatch.delenv("LATTICE_ENCRYPTION_KEY", raising=False)
        with pytest.raises(LatticeCorruptionError):
            Database(db_path).open()

        with Database(db_path, encryption_key="env-shared-vault-key") as db:
            rows = db.query("MATCH (n:EnvSecret) RETURN n.token AS token").fetchall()
            assert rows[0]["token"] == "ENV_SECRET_9912"

    def test_older_library_without_open_encrypted_falls_back_gracefully(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        lib = get_lib()
        monkeypatch.setattr(lib, "_has_lattice_open_encrypted", False)

        with pytest.raises(LatticeUnsupportedError):
            Database(tmp_path / "old_lib.ltdb", create=True, encryption_key="secret").open()

        # Unencrypted opens continue working against older native libraries
        with Database(tmp_path / "plain.ltdb", create=True) as db:
            with db.write() as txn:
                txn.create_node(labels=["Plain"])
                txn.commit()
