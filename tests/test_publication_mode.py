"""Publication archives retain live ACA data while permanently omitting merge history."""

import shutil
import sqlite3

import pytest

from hpc_campaign.history_storage import BLOCK_TABLES, DICTIONARY_TABLES
from hpc_campaign.info import format_info
from hpc_campaign.manager import Manager, main
from hpc_campaign.merge import MergeError, initialize_connection, install_history, merge, merge_archives
from hpc_campaign.text_compression import read_text_replica


def assert_no_history(con):
    tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "campaign_mode" in tables
    assert not tables.intersection(
        (*BLOCK_TABLES, *DICTIONARY_TABLES, "entity_identity", "change_log", "merge_head", "merge_meta")
    )
    assert not con.execute("SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'aca_%'").fetchall()


def test_publication_mode_survives_reopen_and_edits(tmp_path):
    path = tmp_path / "publication.aca"
    text = tmp_path / "note.txt"
    text.write_text("first")
    manager = Manager(str(path), no_history=True)
    try:
        manager.text(text, name="note.txt", store=True)
        assert not manager.history_enabled
        assert_no_history(manager.con)
        assert manager.info().archive.version == "0.8"
        assert "publication mode; merging unavailable" in format_info(manager.info())
    finally:
        manager.close()
    # No flag is needed to keep history disabled on later invocations.
    text.write_text("updated")
    manager = Manager(str(path))
    try:
        manager.text(text, name="note.txt", store=True)
        dsid = manager.con.execute("SELECT rowid FROM dataset").fetchone()[0]
        assert read_text_replica(str(path), dsid) == b"updated"
        manager.delete_name("note.txt")
        manager.text(text, name="replacement", store=True)
        manager.vacuum()
        assert not manager.history_enabled
        assert_no_history(manager.con)
        with pytest.raises(MergeError, match="publication archive"):
            install_history(manager.con)
        assert manager.con.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        manager.close()


def test_cli_creation_and_reopen(tmp_path, capsys):
    path = tmp_path / "cli.aca"
    text = tmp_path / "note.txt"
    text.write_text("content")
    main(["--no-history", str(path), "text", str(text), "--store", "info"])
    assert "publication mode; merging unavailable" in capsys.readouterr().out
    main([str(path), "text", str(text), "--name", "second", "vacuum"])
    with sqlite3.connect(path) as con:
        assert_no_history(con)
        assert con.execute("SELECT count(*) FROM dataset").fetchone()[0] == 2


def test_no_history_does_not_discard_existing_history(tmp_path):
    path = tmp_path / "normal.aca"
    manager = Manager(str(path))
    manager.open(create=True)
    manager.con.execute("INSERT INTO dataset(name) VALUES ('retained')")
    manager.con.commit()
    manager.close()
    before = path.read_bytes()
    manager = Manager(str(path), no_history=True)
    with pytest.raises(ValueError, match="requires a new archive"):
        manager.open(create=True)
    assert not manager.connected
    assert path.read_bytes() == before


@pytest.mark.parametrize("publication_destination", [True, False])
@pytest.mark.parametrize("apply", [True, False])
def test_merges_reject_publication_sources_and_destinations(tmp_path, publication_destination, apply):
    managers = []
    try:
        for name, no_history in [("destination", publication_destination), ("source", not publication_destination)]:
            manager = Manager(str(tmp_path / (name + ".aca")), no_history=no_history)
            manager.open(create=True)
            managers.append(manager)
        destination, source = managers
        with pytest.raises(MergeError, match="publication archive"):
            destination.merge(source.args.campaign_file_name, apply=apply)
        with pytest.raises(MergeError, match="publication archive"):
            merge_archives(destination.con, [tmp_path / "source.aca"], apply=apply)
        assert not destination.con.in_transaction
    finally:
        for manager in managers:
            manager.close()


def test_publication_copies_cannot_be_merged(tmp_path):
    path = tmp_path / "publication.aca"
    manager = Manager(str(path), no_history=True)
    manager.open(create=True)
    manager.close()
    copy = tmp_path / "copy.aca"
    shutil.copyfile(path, copy)
    output = tmp_path / "merged.aca"
    with pytest.raises(MergeError, match="publication archive"):
        merge([path, copy], output)
    assert not output.exists()


def test_invalid_mode_marker_fails_closed(tmp_path):
    path = tmp_path / "invalid.aca"
    manager = Manager(str(path), no_history=True)
    manager.open(create=True)
    manager.con.execute("DELETE FROM campaign_mode")
    manager.con.commit()
    with pytest.raises(ValueError, match="mode marker"):
        initialize_connection(manager.con)
    manager.close()


def make_history_archive(tmp_path):
    path = tmp_path / "history.aca"
    source = tmp_path / "source.txt"
    source.write_text("embedded content survives history removal")
    manager = Manager(str(path))
    manager.text(source, name="source", store=True)
    return path, manager


def test_remove_history_preserves_application_rows_and_requires_confirmation(tmp_path):
    path, manager = make_history_archive(tmp_path)
    try:
        before = {
            t: [tuple(row) for row in manager.con.execute("SELECT rowid,* FROM " + t)]
            for t in ("dataset", "replica", "host", "directory", "file", "repfiles", "campaign_identity", "info")
        }
        with pytest.raises(ValueError, match="confirm=True"):
            manager.remove_history()
        assert manager.history_enabled
        manager.con.execute("PRAGMA foreign_keys=ON")
        manager.remove_history(confirm=True)
        assert not manager.history_enabled
        assert_no_history(manager.con)
        for table, rows in before.items():
            assert [tuple(row) for row in manager.con.execute("SELECT rowid,* FROM " + table)] == rows
        dsid = manager.con.execute("SELECT rowid FROM dataset").fetchone()[0]
        assert read_text_replica(str(path), dsid) == b"embedded content survives history removal"
        assert manager.con.execute("PRAGMA freelist_count").fetchone()[0] == 0
        manager.con.execute("INSERT INTO dataset(name) VALUES ('after-removal')")
        manager.con.commit()
        manager.remove_history(confirm=True)  # Repeated API calls remain safe.
        assert_no_history(manager.con)
    finally:
        manager.close()


@pytest.mark.parametrize("response", ["", "n", "no", "yes", "Y"])
def test_remove_history_cli_confirmation(tmp_path, monkeypatch, capsys, response):
    path, manager = make_history_archive(tmp_path)
    manager.close()
    before = path.read_bytes()
    prompts = []

    def confirm(prompt):
        prompts.append(prompt)
        return response

    monkeypatch.setattr("builtins.input", confirm)
    main([str(path), "remove-history"])
    output = capsys.readouterr().out
    assert "permanently deletes all change history" in output
    assert "can no longer participate in merges" in output
    assert prompts and "[y/N]" in prompts[0]
    manager = Manager(str(path))
    try:
        manager.open()
        assert manager.history_enabled == (response not in {"yes", "Y"})
        if response not in {"yes", "Y"}:
            assert path.read_bytes() == before
        else:
            assert_no_history(manager.con)
    finally:
        manager.close()


@pytest.mark.parametrize("interruption", [EOFError, KeyboardInterrupt])
def test_remove_history_cli_interruption_cancels(tmp_path, monkeypatch, interruption):
    path, manager = make_history_archive(tmp_path)
    manager.close()
    before = path.read_bytes()

    def interrupted(prompt):
        raise interruption

    monkeypatch.setattr("builtins.input", interrupted)
    main([str(path), "remove-history"])
    assert path.read_bytes() == before


def test_remove_history_failure_is_atomic(tmp_path):
    _path, manager = make_history_archive(tmp_path)
    try:
        initial = manager.con.execute("SELECT count(*) FROM change_log").fetchone()[0]

        def deny_drop(action, name, _column, _database, _trigger):
            if action == sqlite3.SQLITE_DROP_TABLE and name == "entity_identity":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        manager.con.set_authorizer(deny_drop)
        with pytest.raises(sqlite3.DatabaseError):
            manager.remove_history(confirm=True)
        manager.con.set_authorizer(None)
        assert manager.history_enabled
        assert manager.con.execute("SELECT count(*) FROM change_log").fetchone()[0] == initial
        manager.con.execute("INSERT INTO dataset(name) VALUES ('still-captured')")
        manager.con.commit()
        assert manager.con.execute("SELECT count(*) FROM change_log").fetchone()[0] == initial + 1
    finally:
        manager.close()


def test_remove_history_rejects_pending_edits(tmp_path):
    _path, manager = make_history_archive(tmp_path)
    try:
        manager.con.execute("INSERT INTO dataset(name) VALUES ('uncommitted')")
        with pytest.raises(MergeError, match="pending edits"):
            manager.remove_history(confirm=True)
        assert manager.con.in_transaction
        assert manager.history_enabled
        manager.con.rollback()
    finally:
        manager.close()


@pytest.mark.parametrize("convert", [False, True])
def test_campaign_reader_reads_publication_archive(tmp_path, convert):
    import adios2

    path = tmp_path / "readable.aca"
    source = tmp_path / "note.txt"
    payload = b"publication content"
    source.write_bytes(payload)
    manager = Manager(str(path), no_history=not convert)
    try:
        manager.text(source, name="note", store=True)
        if convert:
            manager.remove_history(confirm=True)
    finally:
        manager.close()
    io = adios2.Adios().declare_io("publication-reader")
    io.set_engine("Campaign")
    io.set_parameters({"CachePath": str(tmp_path / "cache")})
    with adios2.FileReader(io, str(path)) as reader:
        assert reader.read("note").tobytes() == payload
