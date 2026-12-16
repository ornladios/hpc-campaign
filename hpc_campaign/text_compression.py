"""Compression formats for text replicas (independent of embedded blob wrapping)."""

import bz2
import gzip
import lzma
import sqlite3
import zlib
from contextlib import closing
from io import BytesIO
from pathlib import Path
from socket import getfqdn, gethostname
from typing import Any, BinaryIO

import lz4.frame  # type: ignore[import-untyped]
import zstandard

from .config import Config

TEXT_COMPRESSION_SUFFIXES = {
    ".zst": "zstd",
    ".zstd": "zstd",
    ".gz": "gzip",
    ".xz": "xz",
    ".bz2": "bzip2",
    ".lz4": "lz4",
}
BINARY_CONTAINER_SUFFIXES = {
    ".tar",
    ".cpio",
    ".ar",
    ".zip",
    ".7z",
    ".rar",
    ".iso",
    ".img",
    ".squashfs",
    ".h5",
    ".hdf5",
    ".hdf",
    ".nc",
    ".netcdf",
    ".bp",
    ".npy",
    ".npz",
    ".parquet",
    ".arrow",
    ".feather",
    ".fits",
    ".fit",
    ".root",
}


def read_text_replica(archive: str, dsid: int) -> bytes | None:
    """Decode a live embedded or local TEXT replica; defer remote reads to ADIOS."""
    local_hosts = {getfqdn(), gethostname(), getfqdn().split(".")[0], Config().host_name}
    local_hosts.discard("")
    with closing(sqlite3.connect(Path(archive).resolve().as_uri() + "?mode=ro", uri=True)) as connection:
        has_storage = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='text_storage'"
        ).fetchone()
        for replica_id, keyid, wrapped, data, archive_id, name, directory, host, longhost in connection.execute(
            "SELECT r.rowid, r.keyid, f.compression, f.data, r.archiveid, r.name, "
            "dir.name, h.hostname, h.longhostname FROM replica r "
            "JOIN dataset d ON d.rowid=r.datasetid "
            "JOIN directory dir ON dir.rowid=r.dirid JOIN host h ON h.rowid=r.hostid "
            "LEFT JOIN repfiles rf ON rf.replicaid=r.rowid LEFT JOIN file f ON f.fileid=rf.fileid "
            "WHERE d.rowid=? AND d.fileformat='TEXT' AND d.deltime=0 AND r.deltime=0 "
            "ORDER BY (f.data IS NOT NULL) DESC, r.rowid DESC, f.fileid DESC",
            (dsid,),
        ).fetchall():
            if data is None:
                if not local_hosts.intersection((host, longhost)):
                    continue
                try:
                    if archive_id:
                        data = _read_tar_text(connection, archive_id, replica_id, directory)
                        if data is None:
                            continue
                    else:
                        data = (Path(directory) / name).read_bytes()
                except (FileNotFoundError, PermissionError):
                    continue
            if keyid and int(keyid) > 0:
                raise ValueError(f"Cannot index encrypted TEXT dataset {dsid} in {archive}")
            storage = (
                connection.execute("SELECT compression FROM text_storage WHERE replicaid=?", (replica_id,)).fetchone()
                if has_storage
                else None
            )
            return decode_text(zlib.decompress(data) if wrapped else bytes(data), storage[0] if storage else "none")
    return None


def _read_tar_text(connection: sqlite3.Connection, archive_id: int, replica_id: int, directory: str) -> bytes | None:
    """Read the exact stored bytes of a local TAR text replica."""
    entry = connection.execute(
        "SELECT a.tarname, i.offset_data, i.size FROM archive a "
        "JOIN archiveidx i ON i.archiveid=a.rowid "
        "WHERE a.rowid=? AND i.replicaid=? AND i.filename=''",
        (archive_id, replica_id),
    ).fetchone()
    if entry is None or not entry[0]:
        return None
    tarname, offset, size = entry
    with (Path(directory) / tarname).open("rb") as source:
        source.seek(offset)
        data = source.read(size)
    if len(data) != size:
        raise EOFError(f"Incomplete TAR text replica {replica_id} in {tarname}")
    return data


def decode_text(payload: bytes, codec: str) -> bytes:
    """Decode source compression independently of the embedded blob wrapper."""
    if codec == "none":
        return payload
    reader: Any
    with BytesIO(payload) as source:
        if codec == "zstd":
            reader = zstandard.ZstdDecompressor().stream_reader(source, read_across_frames=True)
        elif codec == "gzip":
            reader = gzip.GzipFile(fileobj=source)
        elif codec == "xz":
            reader = lzma.LZMAFile(source)
        elif codec == "bzip2":
            reader = bz2.BZ2File(source)
        elif codec == "lz4":
            reader = lz4.frame.open(source, "rb")
        else:
            raise ValueError(f"Unsupported TEXT compression: {codec}")
        with reader:
            return reader.read()


def text_dataset_name(filename: str) -> str:
    """Omit text compression suffixes but preserve binary container filenames."""
    suffix = Path(filename).suffix
    if suffix.lower() not in TEXT_COMPRESSION_SUFFIXES:
        return filename
    uncompressed = filename[: -len(suffix)]
    if Path(uncompressed).suffix.lower() in BINARY_CONTAINER_SUFFIXES:
        return filename
    return uncompressed


def inspect_text_storage(filename: str) -> tuple[str, int]:
    """Validate a compressed stream and count decoded bytes without retaining them."""
    with open(filename, "rb") as source:
        return inspect_text_stream(source, filename)


def inspect_text_stream(source: BinaryIO, filename: str) -> tuple[str, int]:
    """Validate a seekable source without staging it on the filesystem."""
    suffix = Path(filename).suffix.lower()
    codec = TEXT_COMPRESSION_SUFFIXES.get(suffix)
    if codec is None:
        source.seek(0, 2)
        return "none", source.tell()
    decoded: Any
    if codec == "zstd":
        decoder = zstandard.ZstdDecompressor().decompressobj()
        length = 0
        while block := source.read(4096):
            while block:
                if decoder.eof:
                    decoder = zstandard.ZstdDecompressor().decompressobj()
                length += len(decoder.decompress(block))
                block = decoder.unused_data
        if not decoder.eof:
            raise EOFError("Incomplete zstd text stream")
        return codec, length
    if codec == "gzip":
        decoded = gzip.GzipFile(fileobj=source)
    elif codec == "xz":
        decoded = lzma.LZMAFile(source)
    elif codec == "bzip2":
        decoded = bz2.BZ2File(source)
    else:
        decoded = lz4.frame.open(source, "rb")
    length = 0
    with decoded:
        while block := decoded.read(1024 * 1024):
            length += len(block)
    return codec, length
