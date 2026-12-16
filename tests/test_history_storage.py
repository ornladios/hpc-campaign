"""Normalized history retains portable meaning across independent dictionaries."""

import json
import shutil
import sqlite3

import pytest

from hpc_campaign.history_storage import BLOCK_TABLES, DICTIONARY_TABLES, HistoryStorage
from hpc_campaign.manager import Manager
from hpc_campaign.merge import MergeError, _history, _verify_snapshot, initialize_connection


def manager_at(tmp_path, name="a.aca"):
    manager = Manager(str(tmp_path / name), campaign_store=str(tmp_path))
    manager.open(create=True)
    return manager


@pytest.mark.parametrize(
    "name",
    [
        "",
        "plain",
        "123/123.com.zst",
        "123/properties.json",
        "μ/μ.xyz",
        "x//x.com",
        "/root/file",
        "a/",
        "a/{CID}.com",
        "line\nbreak",
    ],
)
def test_filename_dictionary_round_trip(tmp_path, name):
    manager = manager_at(tmp_path)
    try:
        storage = HistoryStorage(manager.con)
        value = json.dumps(
            {"name": name, "other": {"name": "leave nested user metadata alone"}}, sort_keys=True, separators=(",", ":")
        )
        packed = storage.encode_value(value)
        assert isinstance(json.loads(packed)["name"], list)
        assert storage.decode_value(packed) == value
    finally:
        manager.close()


def test_uuid_transaction_and_role_normalization(tmp_path):
    manager = manager_at(tmp_path)
    try:
        for name in ["123/properties.json", "456/properties.json", "123/123.xyz", "456/456.xyz"]:
            manager.con.execute("INSERT INTO dataset(name) VALUES (?)", (name,))
        assert manager.con.execute("SELECT count(*) FROM history_transaction").fetchone()[0] == 1
        assert manager.con.execute("SELECT count(*) FROM history_kind").fetchone()[0] == 1
        assert manager.con.execute("SELECT count(*) FROM history_path").fetchone()[0] == 2
        assert manager.con.execute("SELECT count(*) FROM history_role").fetchone()[0] == 2
        for table in ["change_log", "entity_identity", "history_transaction"]:
            assert {tuple(r) for r in manager.con.execute(f"SELECT typeof(uuid),length(uuid) FROM {table}")} == {
                ("blob", 16)
            }
        assert {r[0] for r in manager.con.execute("SELECT length(parents) FROM history_tail")} == {0, 16}
        assert manager.con.execute("SELECT count(*) FROM history_tail WHERE object_key IS NOT NULL").fetchone()[0] == 0
        assert not {"entity_uuid", "kind", "writer", "transaction_uuid"} & {
            r[1] for r in manager.con.execute("PRAGMA table_info(change_log)")
        }
        _verify_snapshot(manager.con, _history(manager.con))
        assert not manager.con.execute("SELECT name FROM sqlite_master WHERE type='view'").fetchall()
        assert HistoryStorage(manager.con).records() == _history(manager.con)
    finally:
        manager.close()


def test_dictionary_allocations_roll_back_with_application_rows(tmp_path):
    manager = manager_at(tmp_path)
    try:
        tables = (*DICTIONARY_TABLES, *BLOCK_TABLES, "entity_identity", "change_log", "merge_head")
        counts = {t: manager.con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables}
        manager.con.execute("SAVEPOINT import")
        manager.con.execute("INSERT INTO dataset(name) VALUES ('123/properties.json')")
        manager.con.execute("ROLLBACK TO import")
        manager.con.execute("RELEASE import")
        assert counts == {t: manager.con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables}
    finally:
        manager.close()


def test_fork_dictionaries_are_local_and_merges_remain_portable(tmp_path):
    a = manager_at(tmp_path)
    a.con.commit()
    shutil.copyfile(tmp_path / "a.aca", tmp_path / "b.aca")
    b = manager_at(tmp_path, "b.aca")
    try:
        a.con.execute("INSERT INTO dataset(name) VALUES ('123/123.xyz')")
        b.con.execute("INSERT INTO host(hostname) VALUES ('remote')")
        b.con.execute("INSERT INTO dataset(name) VALUES ('456/properties.json')")
        b.con.execute("INSERT INTO dataset(name) VALUES ('456/456.xyz')")
        for manager in (a, b):
            manager.con.commit()
        assert (
            a.con.execute("SELECT id FROM history_kind WHERE name='dataset'").fetchone()[0]
            != b.con.execute("SELECT id FROM history_kind WHERE name='dataset'").fetchone()[0]
        )
        original = (tmp_path / "b.aca").read_bytes()
        assert not a.merge(tmp_path / "b.aca").conflicts
        assert (tmp_path / "b.aca").read_bytes() == original
        assert a.merge(tmp_path / "b.aca", apply=True).applied
        assert b.merge(tmp_path / "a.aca", apply=True).applied
        assert _history(a.con) == _history(b.con)
        for manager in (a, b):
            assert {r[0] for r in manager.con.execute("SELECT name FROM dataset")} == {
                "123/123.xyz",
                "456/properties.json",
                "456/456.xyz",
            }
            _verify_snapshot(manager.con, _history(manager.con))
            assert not manager.con.execute("PRAGMA foreign_key_check").fetchall()
    finally:
        a.close()
        b.close()


def test_missing_dictionary_entry_rejects_history(tmp_path):
    manager = manager_at(tmp_path)
    try:
        manager.con.execute("INSERT INTO dataset(name) VALUES ('123/properties.json')")
        manager.con.execute("DELETE FROM history_role")
        with pytest.raises(MergeError, match="Invalid history storage"):
            _history(manager.con)
    finally:
        manager.close()


@pytest.mark.parametrize("protocol", [1, 2])
def test_experimental_protocol_is_rejected(protocol):
    with sqlite3.connect(":memory:") as con:
        con.execute("CREATE TABLE merge_meta (baseline TEXT, protocol INTEGER)")
        con.execute("INSERT INTO merge_meta VALUES ('experimental',?)", (protocol,))
        with pytest.raises(MergeError, match="Unsupported merge protocol; rebuild"):
            initialize_connection(con)


def test_capture_after_statement_abort_and_savepoint_rollback(tmp_path):
    """Reused row IDs must retain neither history nor identities from failed writes."""
    manager = manager_at(tmp_path)
    try:
        manager.con.execute("INSERT INTO dataset(name) VALUES ('retained')")
        manager.con.commit()
        manager.con.execute(
            "CREATE TEMP TRIGGER reject_dataset BEFORE INSERT ON dataset "
            "WHEN NEW.name='rejected' BEGIN SELECT RAISE(ABORT, 'rejected'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="rejected"):
            manager.con.execute("INSERT INTO dataset(name) VALUES ('rolled-back'),('rejected')")
        manager.con.execute("SAVEPOINT provisional")
        manager.con.execute("INSERT INTO dataset(name) VALUES ('also-rolled-back')")
        manager.con.execute("ROLLBACK TO provisional")
        manager.con.execute("RELEASE provisional")
        manager.con.execute("INSERT INTO dataset(name) VALUES ('replacement')")
        manager.con.commit()
        history = _history(manager.con)
        _verify_snapshot(manager.con, history)
        assert {row[0] for row in manager.con.execute("SELECT name FROM dataset")} == {"retained", "replacement"}
        assert len(history) == 2
        assert {op["sequence"] for op in history.values()} == {1, 2}
        assert manager.con.execute("SELECT count(*) FROM entity_identity").fetchone()[0] == 2
        assert not manager.con.execute("PRAGMA foreign_key_check").fetchall()
    finally:
        manager.close()
