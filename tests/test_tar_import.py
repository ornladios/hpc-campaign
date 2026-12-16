"""Direct TAR ingestion and destination metadata."""

import io
import json
import re
import tarfile
import uuid
from pathlib import Path

import pytest
from PIL import Image

from hpc_campaign.history_storage import HistoryStorage
from hpc_campaign.manager import Manager
from hpc_campaign.merge import _history, _verify_snapshot
from hpc_campaign.taridx import create_tar_index


def assert_final_tar_history(manager, tar):
    """Reader staging paths must never become recorded dataset locations."""
    history = _history(manager.con)
    assert not any(op["kind"] in {"dataset", "replica"} and op["action"] != "insert" for op in history.values())
    for dataset_uuid, name in manager.con.execute(
        "SELECT d.uuid, r.name FROM dataset d JOIN replica r ON r.datasetid=d.rowid"
    ):
        assert dataset_uuid == uuid.uuid3(uuid.NAMESPACE_URL, f"{tar.resolve()}#{name}").hex
    archive_uuid = HistoryStorage(manager.con).identity("archive", 1)
    names = {row[0] for row in manager.con.execute("SELECT name FROM replica")}
    for op in history.values():
        if op["kind"] != "replica":
            continue
        replica = json.loads(op["after_value"])
        assert replica["name"] in names
        assert replica["archiveid"] == {"ref": ["archive", archive_uuid]}
    assert not any("campaign-tar-" in op["before_value"] + op["after_value"] for op in history.values())
    _verify_snapshot(manager.con, history)


@pytest.mark.parametrize("kind", ["text", "compressed", "image"])
@pytest.mark.parametrize("embedded", [False, True])
def test_tar_history_records_final_location(tmp_path, monkeypatch, kind, embedded):
    import zstandard  # pylint: disable=import-outside-toplevel

    name, data = "molecule/note.txt", b"final location only\n"
    if kind == "compressed":
        name += ".zst"
        data = zstandard.ZstdCompressor().compress(data)
    elif kind == "image":
        name = "molecule/plot.png"
        image = io.BytesIO()
        Image.new("RGB", (3, 4)).save(image, format="PNG")
        data = image.getvalue()
    tar = tmp_path / "objects.tar"
    with tarfile.open(tar, "w") as archive:
        member = tarfile.TarInfo(name)
        member.size = len(data)
        archive.addfile(member, io.BytesIO(data))
    index = tmp_path / "objects.idx"
    create_tar_index(str(tar), str(index))
    if embedded:
        index.write_text(index.read_text().rstrip() + ",embed\n")

    def no_staging(*args, **kwargs):
        raise AssertionError("Text and images must not use filesystem staging")

    monkeypatch.setattr("hpc_campaign.tar_import.tempfile.TemporaryDirectory", no_staging)
    manager = Manager(str(tmp_path / "history.aca"), campaign_store=str(tmp_path))
    try:
        manager.tar(tar, index, host="storage", directory="/final/location", protocol="https")
        assert_final_tar_history(manager, tar)
        identities = [tuple(row) for row in manager.con.execute("SELECT * FROM entity_identity")]
        history = [op for op in _history(manager.con).values() if op["kind"] not in {"host", "directory", "archive"}]
        manager.tar(tar, index, host="storage", directory="/final/location", protocol="https")
        assert_final_tar_history(manager, tar)
        assert identities == [tuple(row) for row in manager.con.execute("SELECT * FROM entity_identity")]
        assert history == [
            op for op in _history(manager.con).values() if op["kind"] not in {"host", "directory", "archive"}
        ]
    finally:
        manager.close()


@pytest.mark.parametrize("embedded", [False, True])
def test_tar_reimport_records_real_changes(tmp_path, embedded):
    from hpc_campaign.text_compression import read_text_replica  # pylint: disable=import-outside-toplevel

    tar = tmp_path / "changing.tar"
    index = tmp_path / "changing.idx"
    aca = tmp_path / "changing.aca"
    manager = Manager(str(aca), campaign_store=str(tmp_path))
    try:
        for data in [b"original", b"updated content"]:
            with tarfile.open(tar, "w") as archive:
                member = tarfile.TarInfo("note.txt")
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))
            create_tar_index(str(tar), str(index))
            # Initially embedded; the replacement may use only external storage.
            if embedded or data == b"original":
                index.write_text(index.read_text().rstrip() + ",embed\n")
            manager.tar(tar, index)
            _verify_snapshot(manager.con, _history(manager.con))
        assert manager.con.execute("SELECT count(*) FROM replica").fetchone()[0] == 1
        assert manager.con.execute("SELECT count(*) FROM repfiles").fetchone()[0] == int(embedded)
        history = _history(manager.con)
        assert not any(op["kind"] == "dataset" and op["action"] == "update" for op in history.values())
        updates = [op for op in history.values() if op["kind"] == "replica" and op["action"] == "update"]
        assert len(updates) == 1
        before, after = (json.loads(updates[0][field]) for field in ("before_value", "after_value"))
        assert {key for key in before if before[key] != after[key]} == {"size"}
        dsid = manager.con.execute("SELECT rowid FROM dataset").fetchone()[0]
        assert read_text_replica(str(aca), dsid) == b"updated content"
    finally:
        manager.close()


def test_tar_import(tmp_path):
    tar = tmp_path / "objects.tar"
    image = io.BytesIO()
    Image.new("RGB", (3, 4)).save(image, format="PNG")
    with tarfile.open(tar, "w") as archive:
        for name, data in [("a.txt", b"hello"), ("b.txt", b"skip"), ("plot.png", image.getvalue())]:
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    index = tmp_path / "objects.idx"
    create_tar_index(str(tar), str(index))
    index.write_text(index.read_text().replace('"a.txt"', '"a.txt",embed'))
    manager = Manager(str(tmp_path / "test.aca"), campaign_store=str(tmp_path))
    try:
        manager.text(tar.parent / "objects.idx", name="a.txt")
        manager.tar(tar, index, exclude_patterns=[r"b\.txt"], host="storage", directory="/collection", protocol="https")
        assert manager.cur.execute("SELECT count(*) FROM dataset").fetchone()[0] == 2
        assert manager.cur.execute("SELECT count(*) FROM archiveidx").fetchone()[0] == 2
        assert manager.cur.execute("SELECT count(*) FROM replica WHERE archiveid>0").fetchone()[0] == 2
        assert manager.cur.execute("SELECT count(*) FROM repfiles").fetchone()[0] == 1
        assert tuple(manager.cur.execute("SELECT system, tarname FROM archive").fetchone()) == ("https", "objects.tar")
        assert manager.cur.execute("SELECT name FROM directory WHERE name='/collection'").fetchone()
        manager.tar(tar, index, exclude_patterns=[r"b\.txt"], host="storage", directory="/collection", protocol="https")
        assert manager.cur.execute("SELECT count(*) FROM archiveidx").fetchone()[0] == 2
        with pytest.raises(re.error):
            manager.tar(tar, include_patterns=["["])
    finally:
        manager.close()


@pytest.mark.parametrize("no_history", [False, True])
def test_tar_data(tmp_path, monkeypatch, no_history):
    import adios2  # pylint: disable=import-outside-toplevel
    import h5py  # pylint: disable=import-outside-toplevel
    import numpy as np  # pylint: disable=import-outside-toplevel

    bp = tmp_path / "run.bp"
    with adios2.Stream(str(bp), "w") as stream:
        stream.write("temperature", np.arange(4))
    hdf = tmp_path / "run.h5"
    with h5py.File(hdf, "w") as output:
        output["temperature"] = np.arange(4)
    tar = tmp_path / "data.tar"
    with tarfile.open(tar, "w") as archive:
        archive.add(bp, arcname="run.bp")
        archive.add(bp, arcname="second.bp")
        archive.add(hdf, arcname="run.h5")
    import tempfile

    staging_calls = []
    original_temporary = tempfile.TemporaryDirectory

    def shared_staging(*args, **kwargs):
        directory = original_temporary(*args, **kwargs)
        staging_calls.append(directory.name)
        return directory

    monkeypatch.setattr("hpc_campaign.tar_import.tempfile.TemporaryDirectory", shared_staging)
    original_extract = tarfile.TarFile.extractfile

    def metadata_only(archive, member):
        assert not Path(member.name).name.startswith("data.")
        return original_extract(archive, member)

    monkeypatch.setattr(tarfile.TarFile, "extractfile", metadata_only)
    manager = Manager(str(tmp_path / "data.aca"), campaign_store=str(tmp_path), no_history=no_history)
    try:
        manager.tar(tar)
        assert {tuple(row) for row in manager.cur.execute("SELECT name, fileformat FROM dataset")} == {
            ("run.bp", "ADIOS"),
            ("second.bp", "ADIOS"),
            ("run.h5", "HDF5"),
        }
        assert manager.cur.execute("SELECT count(*) FROM replica WHERE archiveid>0").fetchone()[0] == 3
        assert len(staging_calls) == 1
        assert not Path(staging_calls[0]).exists()
        assert manager.cur.execute("SELECT count(*) FROM archiveidx").fetchone()[0] > 2
        if not no_history:
            assert_final_tar_history(manager, tar)
    finally:
        manager.close()


@pytest.mark.parametrize("embedded", [False, True])
@pytest.mark.parametrize("compressed", [False, True])
@pytest.mark.parametrize("no_history", [False, True])
def test_index_tar_json(tmp_path, embedded, compressed, no_history):
    import json  # pylint: disable=import-outside-toplevel

    import zstandard  # pylint: disable=import-outside-toplevel

    from hpc_campaign.index import Index  # pylint: disable=import-outside-toplevel
    from hpc_campaign.text_compression import read_text_replica  # pylint: disable=import-outside-toplevel

    payload = json.dumps({"name": "molecule", "mass": 42.5}).encode()
    name = "molecule/properties.json" + (".zst" if compressed else "")
    data = zstandard.ZstdCompressor().compress(payload) if compressed else payload
    tar = tmp_path / "json.tar"
    with tarfile.open(tar, "w") as archive:
        member = tarfile.TarInfo(name)
        member.size = len(data)
        archive.addfile(member, io.BytesIO(data))
    idx = tmp_path / "json.tar.idx"
    create_tar_index(str(tar), str(idx))
    if embedded:
        idx.write_text(idx.read_text().rstrip() + ",embed\n")
    aca = tmp_path / "json.aca"
    manager = Manager(str(aca), campaign_store=str(tmp_path), no_history=no_history)
    try:
        manager.tar(tar, idx)
        dsid = manager.cur.execute("SELECT rowid FROM dataset").fetchone()[0]
    finally:
        manager.close()
    if embedded:
        tar.unlink()
    assert read_text_replica(str(aca), dsid) == payload
    index = Index(str(tmp_path / "json.acx"), campaign_store=str(tmp_path))
    try:
        index.add([str(aca)])
        values = {name: json.loads(value) for name, value in index.con.execute("SELECT name, value FROM variables")}
        assert values == {"Name": "molecule", "Mass": 42.5}
    finally:
        index.close()


@pytest.mark.parametrize("payload", [b"", b"hello"])
def test_embed_epoch_text_without_staging(tmp_path, payload):
    import zlib

    tar = tmp_path / "epoch.tar"
    with tarfile.open(tar, "w") as archive:
        member = tarfile.TarInfo("empty.txt")
        member.size = len(payload)
        archive.addfile(member, io.BytesIO(payload))
    idx = tmp_path / "epoch.idx"
    create_tar_index(str(tar), str(idx))
    idx.write_text(idx.read_text().rstrip() + ",embed\n")
    manager = Manager(str(tmp_path / "epoch.aca"), campaign_store=str(tmp_path))
    try:
        manager.tar(tar, idx)
        data, timestamp = manager.con.execute("SELECT data,modtime FROM file").fetchone()
        assert zlib.decompress(data) == payload
        assert timestamp == 0
    finally:
        manager.close()
