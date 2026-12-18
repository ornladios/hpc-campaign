"""Creation of an offline catalogue whose only live replicas are in a Globus TAR."""

import sqlite3
import tarfile
from pathlib import Path

import pytest

from examples.create_globus_campaign import read_globus_info as read_example_globus_info
from hpc_campaign.taridx import create_tar_index
from tests.globus_tar_helpers import create_campaign, read_globus_info

COLLECTION = "00000000-0000-4000-8000-000000000001"


@pytest.fixture
def inputs(tmp_path):
    tar_path = tmp_path / "data.tar"
    source = Path(__file__).resolve().parents[1] / "testdata"
    with tarfile.open(tar_path, "w") as archive:
        for name in ("heat_10_15.bp", "heat_10_15.h5", "T_10_15_00000.png", "readme"):
            archive.add(source / name, arcname=name)
    index = tmp_path / "data.tar.idx"
    create_tar_index(str(tar_path), str(index))
    info = tmp_path / "data.globus_info"
    info.write_text(
        f"Globus Collection: Private test\nhttps://app.globus.org/file-manager?origin_id={COLLECTION}"
        "&origin_path=%2Fprivate%2F\nHTTPS URL:\nhttps://collection.example.org/private/data.tar\n"
    )
    return tar_path, index, info


def test_create_globus_tar_campaign(inputs, tmp_path):
    output = tmp_path / "campaign.aca"
    create_campaign(*inputs, output)
    with sqlite3.connect(output) as connection:
        assert connection.execute("pragma integrity_check").fetchone()[0] == "ok"
        live = connection.execute(
            "select d.name, h.hostname, h.default_protocol, a.tarname, dir.name "
            "from replica r join dataset d on d.rowid=r.datasetid "
            "join host h on h.rowid=r.hostid join archive a on a.rowid=r.archiveid "
            "join directory dir on dir.rowid=r.dirid where r.deltime=0"
        ).fetchall()
        assert len(live) == 4
        assert {row[1:] for row in live} == {(COLLECTION, "globus", "data.tar", "/private")}
        assert connection.execute("select count(*) from replica where deltime=0 and archiveid=0").fetchone()[0] == 0
        offsets = connection.execute(
            "select d.name, a.filename, a.offset_data, a.size from archiveidx a "
            "join replica r on r.rowid=a.replicaid join dataset d on d.rowid=r.datasetid"
        ).fetchall()
        with tarfile.open(inputs[0]) as archive:
            for dataset, filename, offset, size in offsets:
                member = archive.getmember(dataset + "/" + filename if filename else dataset)
                assert (offset, size) == (member.offset_data, member.size)
        # BP and HDF5 surrogates survive retirement of temporary local replicas.
        assert (
            connection.execute(
                "select count(*) from repfiles rf join replica r on r.rowid=rf.replicaid where r.deltime=0"
            ).fetchone()[0]
            >= 2
        )
    original = output.read_bytes()
    with pytest.raises(FileExistsError):
        create_campaign(*inputs, output)
    assert output.read_bytes() == original


def test_reject_mismatched_index(inputs, tmp_path):
    inputs[1].write_text('0,0,1,2,"wrong"\n')
    output = tmp_path / "bad.aca"
    with pytest.raises(ValueError, match="do not match"):
        create_campaign(*inputs, output)
    assert not output.exists()


def test_parse_info(inputs):
    assert read_globus_info(inputs[2]) == (COLLECTION, "https://collection.example.org", "/private", "data.tar")


def test_example_parse_info(inputs):
    assert read_example_globus_info(inputs[2]) == (
        "Private test",
        COLLECTION,
        "https://collection.example.org",
        "/private",
        "data.tar",
    )


@pytest.mark.parametrize("header", ["", "Globus Collection:   ", "Other header"])
def test_example_requires_collection_name(inputs, header):
    info = inputs[2]
    info.write_text(header + "\n" + "\n".join(info.read_text().splitlines()[1:]))
    with pytest.raises(ValueError, match="must start with"):
        read_example_globus_info(info)
