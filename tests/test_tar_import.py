"""Direct TAR ingestion and destination metadata."""

import io
import json
import re
import tarfile
import uuid

import pytest
from PIL import Image

from hpc_campaign.manager import Manager
from hpc_campaign.merge import _history, _verify_snapshot
from hpc_campaign.taridx import create_tar_index


def assert_final_tar_history(manager, tar):
    """Reader staging paths must never become recorded dataset locations."""
    assert not manager.con.execute(
        "SELECT 1 FROM change_log WHERE kind IN ('dataset', 'replica') AND action != 'insert'"
    ).fetchall()
    for dataset_uuid, name in manager.con.execute(
        "SELECT d.uuid, r.name FROM dataset d JOIN replica r ON r.datasetid=d.rowid"
    ):
        assert dataset_uuid == uuid.uuid3(uuid.NAMESPACE_URL, f"{tar.resolve()}#{name}").hex
    archive_uuid = manager.con.execute("SELECT uuid FROM entity_identity WHERE kind='archive'").fetchone()[0]
    names = {row[0] for row in manager.con.execute("SELECT name FROM replica")}
    for (value,) in manager.con.execute("SELECT after_value FROM change_log WHERE kind='replica'"):
        replica = json.loads(value)
        assert replica["name"] in names
        assert replica["archiveid"] == {"ref": ["archive", archive_uuid]}
    assert not manager.con.execute(
        "SELECT 1 FROM change_log WHERE before_value LIKE '%campaign-tar-%' OR after_value LIKE '%campaign-tar-%'"
    ).fetchall()
    _verify_snapshot(manager.con, _history(manager.con))


@pytest.mark.parametrize("kind", ["text", "compressed", "image"])
@pytest.mark.parametrize("embedded", [False, True])
def test_tar_history_records_final_location(tmp_path, kind, embedded):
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
    manager = Manager(str(tmp_path / "history.aca"), campaign_store=str(tmp_path))
    try:
        manager.tar(tar, index, host="storage", directory="/final/location", protocol="https")
        assert_final_tar_history(manager, tar)
        identities = [tuple(row) for row in manager.con.execute("SELECT * FROM entity_identity")]
        history = [
            tuple(row)
            for row in manager.con.execute(
                "SELECT * FROM change_log WHERE kind NOT IN ('host', 'directory', 'archive')"
            )
        ]
        manager.tar(tar, index, host="storage", directory="/final/location", protocol="https")
        assert_final_tar_history(manager, tar)
        assert identities == [tuple(row) for row in manager.con.execute("SELECT * FROM entity_identity")]
        assert history == [
            tuple(row)
            for row in manager.con.execute(
                "SELECT * FROM change_log WHERE kind NOT IN ('host', 'directory', 'archive')"
            )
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
        assert not manager.con.execute("SELECT 1 FROM change_log WHERE kind='dataset' AND action='update'").fetchall()
        updates = manager.con.execute(
            "SELECT before_value, after_value FROM change_log WHERE kind='replica' AND action='update'"
        ).fetchall()
        assert len(updates) == 1
        before, after = (json.loads(value) for value in updates[0])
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


def test_tar_data(tmp_path):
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
        archive.add(hdf, arcname="run.h5")
    manager = Manager(str(tmp_path / "data.aca"), campaign_store=str(tmp_path))
    try:
        manager.tar(tar)
        assert {tuple(row) for row in manager.cur.execute("SELECT name, fileformat FROM dataset")} == {
            ("run.bp", "ADIOS"),
            ("run.h5", "HDF5"),
        }
        assert manager.cur.execute("SELECT count(*) FROM replica WHERE archiveid>0").fetchone()[0] == 2
        assert manager.cur.execute("SELECT count(*) FROM archiveidx").fetchone()[0] > 2
        assert_final_tar_history(manager, tar)
    finally:
        manager.close()


@pytest.mark.parametrize("embedded", [False, True])
@pytest.mark.parametrize("compressed", [False, True])
def test_index_tar_json(tmp_path, embedded, compressed):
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
    manager = Manager(str(aca), campaign_store=str(tmp_path))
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
