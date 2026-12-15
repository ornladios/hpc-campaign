"""Compressed source bytes stay compressed until a Campaign reader consumes them."""

import bz2
import gzip
import lzma
import os
import shutil
import sqlite3
import subprocess

import adios2
import lz4.frame
import pytest
import zstandard

from hpc_campaign.index import Index
from hpc_campaign.manager import Manager


@pytest.fixture(scope="module")
def compressed_text_reader_supported(tmp_path_factory):
    """Recognize legacy ADIOS2 wheels without masking decoding failures."""
    root = tmp_path_factory.mktemp("compressed-reader-probe")
    payload = b"compressed TEXT reader capability probe\n" * 10
    encoded = gzip.compress(payload)
    source = root / "probe.gz"
    source.write_bytes(encoded)
    archive = root / "probe.aca"
    manager = Manager(str(archive), campaign_store=str(root))
    try:
        manager.text(str(source), name="probe", store=True)
    finally:
        manager.close()
    io = adios2.Adios().declare_io("compressed-text-probe")
    io.set_engine("Campaign")
    io.set_parameters({"CachePath": str(root / "cache")})
    with adios2.FileReader(io, str(archive)) as reader:
        shape = reader.inquire_variable("probe").shape()
        decoded = reader.read("probe").tobytes()
    if shape == [len(encoded)] and decoded == encoded:
        if os.environ.get("HPC_CAMPAIGN_REQUIRE_COMPRESSED_TEXT") == "1":
            pytest.fail("Loaded ADIOS2 lacks compressed TEXT reading; load the updated ADIOS2 build")
        return False
    assert shape == [len(payload)]
    assert decoded == payload
    return True


@pytest.fixture(
    params=[
        pytest.param(("zst", lambda b: zstandard.ZstdCompressor(write_content_size=False).compress(b)), id="zstd"),
        pytest.param(("gz", gzip.compress), id="gzip"),
        pytest.param(("xz", lzma.compress), id="xz"),
        pytest.param(("bz2", bz2.compress), id="bzip2"),
        pytest.param(("lz4", lz4.frame.compress), id="lz4"),
    ]
)
def text_codec(request):
    return request.param


@pytest.fixture(params=[b"", b"C1=CC=CC=C1\n" * 100, bytes(range(256))], ids=["empty", "smiles", "all-bytes"])
def text_payload(request):
    return request.param


@pytest.fixture(params=[False, True], ids=["local", "embedded"])
def store(request):
    return request.param


@pytest.fixture(params=[False, True], ids=["single", "concatenated"])
def concatenated(request):
    return request.param


@pytest.fixture
def compressed_archive(tmp_path, monkeypatch, store, text_payload, text_codec, concatenated):
    monkeypatch.chdir(tmp_path)
    suffix, encode = text_codec
    payload = text_payload
    source = tmp_path / ("smiles.txt." + suffix)
    encoded = (
        encode(payload[: len(payload) // 2]) + encode(payload[len(payload) // 2 :]) if concatenated else encode(payload)
    )
    source.write_bytes(encoded)
    archive = tmp_path / "text.aca"
    manager = Manager(str(archive), campaign_store=str(tmp_path))
    try:
        manager.text(str(source), name="smiles", store=store)
    finally:
        manager.close()
    if store:
        source.unlink()
    codec = {"zst": "zstd", "gz": "gzip", "xz": "xz", "bz2": "bzip2", "lz4": "lz4"}[suffix]
    return archive, payload, encoded, codec, store


def test_compressed_text_storage(compressed_archive):
    archive, payload, encoded, codec, embedded = compressed_archive
    with sqlite3.connect(archive) as connection:
        assert connection.execute("SELECT fileformat FROM dataset").fetchone()[0] == "TEXT"
        assert connection.execute("SELECT compression, lenorig FROM text_storage").fetchone() == (codec, len(payload))
        if embedded:
            row = connection.execute("SELECT compression, data FROM file").fetchone()
            assert row[0] == 0
            assert bytes(row[1]) == encoded
        else:
            assert connection.execute("SELECT count(*) FROM file").fetchone()[0] == 0


def test_compressed_text(compressed_text_reader_supported, compressed_archive, tmp_path):
    if not compressed_text_reader_supported:
        pytest.skip("Loaded ADIOS2 lacks compressed TEXT reading; use the updated ADIOS2 build")
    archive, payload, _encoded, _codec, _embedded = compressed_archive

    def verify(path, engine, name):
        io = adios2.Adios().declare_io(engine)
        io.set_engine(engine)
        io.set_parameters({"CachePath": str(tmp_path / "cache")})
        with adios2.FileReader(io, str(path)) as reader:
            assert reader.inquire_variable(name).shape() == [len(payload)]
            if payload:
                assert reader.read(name).tobytes() == payload
                assert reader.read(name, start=[1], count=[len(payload) - 1]).tobytes() == payload[1:]

    verify(archive, "Campaign", "smiles")
    index = Index(str(tmp_path / "text.acx"), campaign_store=str(tmp_path))
    index.add([str(archive)])
    names = index.con.execute("SELECT name FROM variables").fetchall()
    assert len(names) == 1
    assert (
        index.con.execute("SELECT t.name FROM datasets d JOIN datasettypes t ON t.typeid=d.type").fetchone()[0]
        == "TEXT"
    )
    index.close()
    verify(tmp_path / "text.acx", "CampaignIndex", str(archive) + "/smiles")


def test_zstd_cli_interoperability(tmp_path):
    if not shutil.which("zstd"):
        pytest.skip("zstd command unavailable")
    payload = b"PubChem SMILES\nC1=CC=CC=C1\n" * 100
    source = tmp_path / "text"
    source.write_bytes(payload)
    encoded = subprocess.run(["zstd", "-q", "-c", str(source)], check=True, capture_output=True).stdout
    assert zstandard.ZstdDecompressor().decompress(encoded) == payload
    source.write_bytes(zstandard.ZstdCompressor().compress(payload))
    assert subprocess.run(["zstd", "-q", "-d", "-c", str(source)], check=True, capture_output=True).stdout == payload


@pytest.mark.parametrize(
    "suffix,command,decode",
    [
        ("gz", "gzip", gzip.decompress),
        ("xz", "xz", lzma.decompress),
        ("bz2", "bzip2", bz2.decompress),
        ("lz4", "lz4", lz4.frame.decompress),
    ],
)
def test_other_cli_formats(tmp_path, suffix, command, decode):
    if not shutil.which(command):
        pytest.skip(f"{command} command unavailable")
    payload = b"C1=CC=CC=C1\n" * 100
    source = tmp_path / ("smiles." + suffix)
    source.write_bytes(payload)
    encoded = subprocess.run([command, "-c"], input=payload, check=True, capture_output=True).stdout
    assert decode(encoded) == payload
    source.write_bytes(encoded)
    from hpc_campaign.text_compression import inspect_text_storage

    assert inspect_text_storage(str(source))[1] == len(payload)


@pytest.mark.parametrize(
    "suffix,encode",
    [
        ("gz", gzip.compress),
        ("xz", lzma.compress),
        ("bz2", bz2.compress),
        ("lz4", lz4.frame.compress),
        ("zst", zstandard.ZstdCompressor().compress),
    ],
)
def test_corrupt_compressed_source(tmp_path, suffix, encode):
    from hpc_campaign.text_compression import inspect_text_storage

    source = tmp_path / ("broken." + suffix)
    source.write_bytes(encode(b"compressed text")[:-2])
    with pytest.raises((EOFError, OSError, ValueError, RuntimeError, zstandard.ZstdError)):
        inspect_text_storage(str(source))


@pytest.mark.parametrize("legacy", [False, True])
def test_merge_compressed_replica_metadata(tmp_path, monkeypatch, legacy):
    monkeypatch.chdir(tmp_path)
    first = Manager(str(tmp_path / "first.aca"), campaign_store=str(tmp_path))
    first.open(create=True)
    if legacy:
        first.con.execute("DROP TABLE text_storage")
        first.con.commit()
    shutil.copyfile(tmp_path / "first.aca", tmp_path / "second.aca")
    second = Manager(str(tmp_path / "second.aca"), campaign_store=str(tmp_path))
    source = tmp_path / "smiles.gz"
    source.write_bytes(gzip.compress(b"C1=CC=CC=C1\n"))
    second.text(source.name, store=True)
    second.close()
    assert first.merge(str(tmp_path / "second.aca"), apply=True).applied
    row = first.con.execute(
        "SELECT compression, lenorig, r.name FROM text_storage t JOIN replica r ON r.rowid=t.replicaid"
    ).fetchone()
    assert tuple(row) == ("gzip", 12, "smiles.gz")
    first.close()


def test_plain_text_keeps_zlib_blob_storage(tmp_path, monkeypatch):
    import zlib

    monkeypatch.chdir(tmp_path)
    payload = b"ordinary text\n" * 100
    (tmp_path / "plain.txt").write_bytes(payload)
    manager = Manager(str(tmp_path / "plain.aca"), campaign_store=str(tmp_path))
    manager.text("plain.txt", store=True)
    assert manager.con.execute("SELECT fileformat FROM dataset").fetchone()[0] == "TEXT"
    row = manager.con.execute("SELECT compression, data FROM file").fetchone()
    assert row[0] == 1
    assert zlib.decompress(bytes(row[1])) == payload
    manager.close()


@pytest.mark.parametrize("preferred", ["plain.txt", "compressed.gz"])
def test_text_dataset_mixes_compressed_and_plain_replicas(
    tmp_path, monkeypatch, preferred, compressed_text_reader_supported
):
    if preferred == "compressed.gz" and not compressed_text_reader_supported:
        pytest.skip("Loaded ADIOS2 lacks compressed TEXT reading; use the updated ADIOS2 build")
    monkeypatch.chdir(tmp_path)
    payload = b"C1=CC=CC=C1\n" * 100
    (tmp_path / "plain.txt").write_bytes(payload)
    (tmp_path / "compressed.gz").write_bytes(gzip.compress(payload))
    archive = tmp_path / "mixed.aca"
    manager = Manager(str(archive), campaign_store=str(tmp_path))
    manager.text("plain.txt", name="smiles")
    manager.text("compressed.gz", name="smiles")
    assert manager.con.execute("SELECT count(*) FROM dataset").fetchone()[0] == 1
    assert manager.con.execute("SELECT fileformat FROM dataset").fetchone()[0] == "TEXT"
    assert {row[0] for row in manager.con.execute("SELECT compression FROM text_storage")} == {"none", "gzip"}
    manager.con.execute("UPDATE replica SET deltime=1 WHERE name != ?", (preferred,))
    manager.con.commit()
    manager.close()
    index_path = tmp_path / "mixed.acx"
    index = Index(str(index_path), campaign_store=str(tmp_path))
    index.add([str(archive)])
    index.close()
    for engine, path, name in (
        ("Campaign", archive, "smiles"),
        ("CampaignIndex", index_path, str(archive) + "/smiles"),
    ):
        io = adios2.Adios().declare_io(engine)
        io.set_engine(engine)
        io.set_parameters({"CachePath": str(tmp_path / "cache")})
        with adios2.FileReader(io, str(path)) as reader:
            assert reader.read(name).tobytes() == payload
