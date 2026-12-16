"""Blocked history preserves fork identity, conflicts, and transaction atomicity."""

import json
import shutil
import sqlite3

import pytest

from hpc_campaign.history_storage import HistoryStorage
from hpc_campaign.manager import Manager
from hpc_campaign.merge import MergeError, _history, _verify_snapshot, merge


@pytest.fixture
def campaigns(tmp_path, monkeypatch):
    # Explicitly choose block boundaries in these tests; test_merge also exercises
    # automatic sealing for every existing merge regression.
    monkeypatch.setattr("hpc_campaign.history_storage.BLOCK_BYTES", 1024 * 1024)
    opened = []

    def open_campaign(name, parent=None):
        if parent is not None:
            parent.con.commit()
            shutil.copyfile(parent.args.campaign_file_name, tmp_path / name)
        manager = Manager(str(tmp_path / name), campaign_store=str(tmp_path))
        manager.open(create=True)
        opened.append(manager)
        return manager

    yield open_campaign
    for manager in opened:
        manager.close()


def seal(manager):
    HistoryStorage(manager.con).seal()
    manager.con.commit()


def blocks(manager):
    return {r[0]: bytes(r[1]) for r in manager.con.execute("SELECT id,data FROM history_block")}


@pytest.mark.parametrize("left_sealed,right_sealed", [(False, False), (False, True), (True, False), (True, True)])
def test_three_diverging_campaigns_with_different_blocks(campaigns, tmp_path, left_sealed, right_sealed):
    a = campaigns("a.aca")
    a.con.execute("INSERT INTO host(hostname) VALUES ('shared')")
    a.con.execute("INSERT INTO dataset(name) VALUES ('original')")
    b, c = campaigns("b.aca", a), campaigns("c.aca", a)
    # Seal the same common operations in one fork, leaving them in another tail.
    seal(c)
    a.con.execute("UPDATE host SET longhostname='local edit'")
    a.con.execute("INSERT INTO dataset(name) VALUES ('123/123.xyz')")
    b.con.execute("DELETE FROM dataset WHERE name='original'")
    b.con.execute("INSERT INTO dataset(name) VALUES ('456/properties.json')")
    b.con.execute("INSERT INTO replica(datasetid,hostid,name) VALUES (1,1,'remote replica')")
    b.con.execute("INSERT INTO file(name,data) VALUES ('embedded',?)", (b"\x00\xffbinary",))
    b.con.execute("INSERT INTO repfiles VALUES (1,1)")
    c.con.execute("INSERT INTO dataset(name) VALUES ('789/trajectory.csv')")
    for manager in (a, b, c):
        manager.con.commit()
    if left_sealed:
        seal(a)
    if right_sealed:
        seal(b)
    immutable = blocks(a)
    source_bytes = (tmp_path / "b.aca").read_bytes()
    assert not a.merge(tmp_path / "b.aca").conflicts
    assert a.merge(tmp_path / "b.aca", apply=True).applied
    assert (tmp_path / "b.aca").read_bytes() == source_bytes
    # A new operation must preserve both parents even when they live in
    # different blocks or in an unsealed tail.
    a.con.execute("INSERT INTO dataset(name) VALUES ('after-merge')")
    a.con.commit()
    latest = list(_history(a.con).values())[-1]
    assert len(json.loads(latest["parents"])) == 2
    seal(a)
    assert immutable.items() <= blocks(a).items()
    assert a.merge(tmp_path / "c.aca", apply=True).applied
    assert c.merge(tmp_path / "a.aca", apply=True).applied
    seal(c)
    assert b.merge(tmp_path / "c.aca", apply=True).applied
    assert a.merge(tmp_path / "b.aca", apply=True).operations == 0
    assert _history(a.con) == _history(b.con) == _history(c.con)
    for manager in (a, b, c):
        assert {r[0] for r in manager.con.execute("SELECT name FROM dataset")} == {
            "123/123.xyz",
            "456/properties.json",
            "789/trajectory.csv",
            "after-merge",
        }
        assert manager.con.execute("SELECT data FROM file").fetchone()[0] == b"\x00\xffbinary"
        assert (
            manager.con.execute("SELECT d.name FROM replica r JOIN dataset d ON d.rowid=r.datasetid").fetchone()[0]
            == "456/properties.json"
        )
        _verify_snapshot(manager.con, _history(manager.con))
        assert not manager.con.execute("PRAGMA foreign_key_check").fetchall()
    # Creating an empty destination must clear blocks/tails along with the index.
    out = tmp_path / "combined.aca"
    assert merge([tmp_path / "a.aca", tmp_path / "b.aca"], out).applied
    combined = campaigns("combined.aca")
    assert _history(combined.con) == _history(a.con)
    _verify_snapshot(combined.con, _history(combined.con))


@pytest.mark.parametrize("right_sealed", [False, True])
@pytest.mark.parametrize("delete", [False, True])
def test_diverging_conflicts_leave_all_storage_unchanged(campaigns, tmp_path, right_sealed, delete):
    a = campaigns("a.aca")
    a.con.execute("INSERT INTO dataset(name) VALUES ('shared')")
    seal(a)
    b = campaigns("b.aca", a)
    a.con.execute("UPDATE dataset SET name='local'")
    b.con.execute("DELETE FROM dataset" if delete else "UPDATE dataset SET name='remote'")
    a.con.commit()
    b.con.commit()
    seal(a)
    if right_sealed:
        seal(b)
    before = a.con.serialize()
    source = (tmp_path / "b.aca").read_bytes()
    assert a.merge(tmp_path / "b.aca").conflicts
    assert a.merge(tmp_path / "b.aca", apply=True).conflicts
    assert a.con.serialize() == before
    assert (tmp_path / "b.aca").read_bytes() == source


def test_automatic_sealing_rolls_back_to_savepoint(campaigns, monkeypatch):
    a = campaigns("a.aca")
    a.con.execute("INSERT INTO dataset(name) VALUES ('retained')")
    a.con.commit()
    original = list(a.con.iterdump())
    a.con.execute("SAVEPOINT partial_import")
    monkeypatch.setattr("hpc_campaign.history_storage.BLOCK_BYTES", 1)
    a.con.execute("INSERT INTO dataset(name) VALUES ('discarded')")
    assert blocks(a)
    a.con.execute("ROLLBACK TO partial_import")
    a.con.execute("RELEASE partial_import")
    assert list(a.con.iterdump()) == original
    _verify_snapshot(a.con, _history(a.con))


@pytest.mark.parametrize("automatic", [False, True])
def test_failure_mid_seal_is_atomic(campaigns, monkeypatch, automatic):
    a = campaigns("a.aca")
    a.con.execute("INSERT INTO dataset(name) VALUES ('retained')")
    a.con.commit()
    original = list(a.con.iterdump())
    if automatic:
        monkeypatch.setattr("hpc_campaign.history_storage.BLOCK_BYTES", 1)
    # Fail after the compressed block and index updates have been written.
    a.con.set_authorizer(
        lambda action, table, *_: (
            sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_DELETE and table == "history_tail" else sqlite3.SQLITE_OK
        )
    )
    with pytest.raises(sqlite3.DatabaseError):
        if automatic:
            a.con.execute("INSERT INTO dataset(name) VALUES ('discarded')")
        else:
            HistoryStorage(a.con).seal()
    a.con.set_authorizer(None)
    a.con.rollback()
    assert list(a.con.iterdump()) == original
    _verify_snapshot(a.con, _history(a.con))


def test_explicit_sealing_does_not_commit_application_changes(campaigns):
    a = campaigns("a.aca")
    a.con.execute("INSERT INTO dataset(name) VALUES ('committed')")
    a.con.commit()
    original = list(a.con.iterdump())
    a.con.execute("INSERT INTO dataset(name) VALUES ('pending')")
    HistoryStorage(a.con).seal()
    assert a.con.in_transaction
    assert blocks(a)
    a.con.rollback()
    assert list(a.con.iterdump()) == original
    _verify_snapshot(a.con, _history(a.con))


def test_merge_sealing_failure_rolls_back_replay_and_storage(campaigns, tmp_path, monkeypatch):
    a = campaigns("a.aca")
    a.con.execute("INSERT INTO dataset(name) VALUES ('shared')")
    b = campaigns("b.aca", a)
    a.con.execute("INSERT INTO dataset(name) VALUES ('local')")
    b.con.execute("INSERT INTO dataset(name) VALUES ('remote')")
    a.con.commit()
    seal(b)
    original = a.con.serialize()
    source = (tmp_path / "b.aca").read_bytes()
    monkeypatch.setattr("hpc_campaign.history_storage.BLOCK_BYTES", 1)
    a.con.set_authorizer(
        lambda action, table, *_: (
            sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_UPDATE and table == "change_log" else sqlite3.SQLITE_OK
        )
    )
    with pytest.raises(sqlite3.DatabaseError):
        a.merge(tmp_path / "b.aca", apply=True)
    a.con.set_authorizer(None)
    assert a.con.serialize() == original
    assert (tmp_path / "b.aca").read_bytes() == source
    assert a.merge(tmp_path / "b.aca", apply=True).applied
    _verify_snapshot(a.con, _history(a.con))


@pytest.mark.parametrize("corruption", ["data", "digest", "count", "position", "missing-tail"])
def test_corruption_rejects_history(campaigns, corruption):
    a = campaigns("a.aca")
    a.con.execute("INSERT INTO dataset(name) VALUES ('retained')")
    if corruption == "missing-tail":
        a.con.execute("DELETE FROM history_tail")
    else:
        seal(a)
        if corruption == "data":
            a.con.execute("UPDATE history_block SET data=?", (b"corrupt frame",))
        elif corruption == "digest":
            a.con.execute("UPDATE history_block SET sha256=?", (bytes(32),))
        elif corruption == "count":
            a.con.execute("UPDATE history_block SET row_count=row_count+1")
        else:
            a.con.execute("UPDATE change_log SET block_position=100")
    with pytest.raises(MergeError, match="Invalid history storage"):
        _history(a.con)


def test_oversized_operation_and_durable_tail(campaigns, tmp_path, monkeypatch):
    a = campaigns("a.aca")
    monkeypatch.setattr("hpc_campaign.history_storage.BLOCK_BYTES", 1024)
    payload = b"\x00\xfflarge blob" * 1024
    a.con.execute("INSERT INTO file(name,data) VALUES ('large',?)", (payload,))
    assert blocks(a)
    a.con.execute("INSERT INTO dataset(name) VALUES ('small tail')")
    a.con.commit()
    assert a.con.execute("SELECT count(*) FROM history_tail").fetchone()[0] == 1
    # Read-only reopening needs no capture function and does not seal the tail.
    with sqlite3.connect((tmp_path / "a.aca").as_uri() + "?mode=ro", uri=True) as con:
        con.row_factory = sqlite3.Row
        _verify_snapshot(con, _history(con))
        assert con.execute("SELECT data FROM file").fetchone()[0] == payload
