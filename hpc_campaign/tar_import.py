"""Import datasets from seekable, uncompressed TAR storage."""

import csv
import re
import shutil
import tarfile
import tempfile
import uuid
from contextlib import ExitStack
from io import BytesIO
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

import adios2  # type: ignore[import-untyped]
import h5py
from PIL import Image

from .hdf5_metadata import walk
from .manager_funcs import (
    add_dataset_to_archive,
    add_file_to_archive,
    add_replica_to_archive,
    add_resolution_to_archive,
    get_host_name,
)
from .merge import ensure_text_storage
from .text_compression import (
    BINARY_CONTAINER_SUFFIXES,
    TEXT_COMPRESSION_SUFFIXES,
    inspect_text_stream,
    text_dataset_name,
)

if TYPE_CHECKING:
    from .manager import Manager


def _members(archive: tarfile.TarFile, index: str | Path | None) -> tuple[list[tarfile.TarInfo], set[str]]:
    embedded: set[str] = set()
    if index is None:
        return list(archive), embedded
    archive_source = archive.fileobj
    if archive_source is None:
        raise ValueError("Cannot read a TAR index from a closed archive")
    members = []
    with open(index, encoding="utf8", newline="") as source:
        for row in csv.reader(source):
            if len(row) not in (5, 6) or (len(row) == 6 and row[5].strip() not in ("", "embed")):
                raise ValueError(f"Invalid TAR index row: {row!r}")
            # Read the real header to preserve timestamps and validate offsets.
            archive_source.seek(int(row[1]))
            member = tarfile.TarInfo.fromtarfile(archive)
            if (member.name, member.offset_data, member.size) != (row[4], int(row[2]), int(row[3])):
                raise ValueError(f"TAR index does not match archive: {row[4]}")
            members.append(member)
            if len(row) == 6 and row[5].strip() == "embed":
                embedded.add(member.name)
    return members, embedded


def _bp_metadata(archive, entries, name, root):
    """ADIOS2 needs a directory, but metadata capture does not need data.*."""
    try:
        for member in entries:
            relative = member.name[len(name) + 1 :]
            if not relative.startswith(("md.", "mmd.")) and relative != "profiling.json":
                continue
            target = root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            source = archive.extractfile(member)
            if source is None:
                raise ValueError(f"Cannot read TAR member: {member.name}")
            with source, target.open("wb") as output:
                shutil.copyfileobj(source, output)
        try:
            with adios2.FileReader(str(root)) as reader:
                yield "metadata", reader.get_metadata()
        except ValueError:
            for target in root.glob("*md.*"):
                yield target.name, target.read_bytes()
        profile = root / "profiling.json"
        if profile.exists():
            yield profile.name, profile.read_bytes()
    finally:
        # Keep one staging directory for the import, without stale BP metadata.
        for child in root.iterdir():
            if child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()


def _register_member(manager, archive, entries, name, kind, dataset, location, embedded):
    # pylint: disable=too-many-locals,too-many-arguments,too-many-positional-arguments
    host_id, dir_id, archive_id = location
    member = entries[0]
    timestamp = int(member.mtime * 1_000_000_000)
    source = archive.extractfile(member)
    if source is None:
        raise ValueError(f"Cannot read TAR member: {name}")
    with source:
        metadata = None
        resolution = None
        codec, length = "none", member.size
        if kind == "text":
            if Path(name).suffix.lower() not in TEXT_COMPRESSION_SUFFIXES:
                if b"\x00" in source.read(8192):
                    return None
                source.seek(0)
            codec, length = inspect_text_stream(source, name)
        elif kind == "image":
            with Image.open(source) as image:
                resolution = image.size
        else:
            with BytesIO() as output:
                with h5py.File(source, "r") as original, h5py.File(output, "w") as target:
                    walk(original, target)
                metadata = output.getvalue()
        dsid = add_dataset_to_archive(
            dataset,
            manager.cur,
            uuid.uuid3(uuid.NAMESPACE_URL, f"{archive.name}#{name}").hex,
            {"text": "TEXT", "image": "IMAGE", "hdf5": "HDF5"}[kind],
            timestamp,
            verbose=False,
        )
        replica = add_replica_to_archive(
            host_id,
            dir_id,
            archive_id,
            0,
            name,
            manager.cur,
            dsid,
            timestamp,
            member.size,
            verbose=False,
        )
        if kind == "text":
            manager.cur.execute(
                "INSERT INTO text_storage VALUES (?, ?, ?) ON CONFLICT(replicaid) DO UPDATE "
                "SET compression=excluded.compression, lenorig=excluded.lenorig",
                (replica, codec, length),
            )
        if resolution is not None:
            add_resolution_to_archive(replica, *resolution, manager.cur, verbose=False)
        if embedded or metadata is not None:
            if metadata is None:
                # Pillow may close its input when its image is closed; reopen the member.
                with archive.extractfile(member) as content:
                    metadata = content.read()
            filename = f"{resolution[0]}x{resolution[1]}{Path(name).suffix}" if resolution else Path(name).name
            add_file_to_archive(
                manager.args,
                name,
                manager.cur,
                replica,
                timestamp,
                filename,
                compress=kind == "hdf5" or (kind == "text" and codec == "none"),
                content=metadata,
            )
        return replica


def _register_bp(manager, archive, entries, name, dataset, location, root):
    # pylint: disable=too-many-arguments,too-many-positional-arguments
    host_id, dir_id, archive_id = location
    timestamp = int(entries[0].mtime * 1_000_000_000)
    dsid = add_dataset_to_archive(
        dataset,
        manager.cur,
        uuid.uuid3(uuid.NAMESPACE_URL, f"{archive.name}#{name}").hex,
        "ADIOS",
        timestamp,
        verbose=False,
    )
    replica = add_replica_to_archive(
        host_id,
        dir_id,
        archive_id,
        0,
        name,
        manager.cur,
        dsid,
        timestamp,
        sum(member.size for member in entries),
        verbose=False,
    )
    for filename, content in _bp_metadata(archive, entries, name, root):
        add_file_to_archive(manager.args, name, manager.cur, replica, timestamp, filename, content=content)
    return replica


def import_tar(  # pylint: disable=too-many-locals,too-many-statements,too-many-arguments,too-many-positional-arguments
    manager: "Manager",
    file: str | Path,
    index: str | Path | None,
    include_patterns: list[str] | None,
    exclude_patterns: list[str] | None,
    host: str | None,
    directory: str | None,
    protocol: str,
) -> None:
    """Use normal metadata readers, retaining only TAR locations and requested blobs."""
    includes = [re.compile(pattern) for pattern in include_patterns or []]
    excludes = [re.compile(pattern) for pattern in exclude_patterns or []]
    path = Path(file).expanduser().resolve()
    with tarfile.open(path, "r:") as archive, ExitStack() as staging:
        bp_root = None
        members, embedded = _members(archive, index)
        groups: dict[str, list[tarfile.TarInfo]] = {}
        for member in members:
            member_path = PurePosixPath(member.name)
            if member_path.is_absolute() or ".." in member_path.parts:
                raise ValueError(f"Unsafe TAR member path: {member.name}")
            if not member.isfile():
                continue
            bp = next((i for i, part in enumerate(member_path.parts) if part.endswith(".bp")), None)
            dataset = PurePosixPath(*member_path.parts[: bp + 1]).as_posix() if bp is not None else member.name
            groups.setdefault(dataset, []).append(member)
        longhost, local_host = get_host_name(manager.args)
        host_id, dir_id, archive_id = manager.add_archival_storage(
            protocol,
            host or local_host,
            directory if directory is not None else str(path.parent),
            path.name,
            longhostname=host or longhost,
        )
        with manager.con:
            ensure_text_storage(manager.con)
            for name, entries in groups.items():
                if includes and not any(pattern.search(name) for pattern in includes):
                    continue
                if any(pattern.search(name) for pattern in excludes):
                    continue
                suffix = Path(name).suffix.lower()
                kind = "data" if suffix in {".bp", ".h5", ".hdf5", ".hdf"} else "text"
                if suffix in {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".tif", ".tiff", ".webp"}:
                    kind = "image"
                if kind == "text" and suffix in BINARY_CONTAINER_SUFFIXES:
                    continue
                dataset = text_dataset_name(name) if kind == "text" else name
                expected = {"text": "TEXT", "image": "IMAGE", "data": "ADIOS" if suffix == ".bp" else "HDF5"}[kind]
                existing = manager.cur.execute("SELECT fileformat FROM dataset WHERE name=?", (dataset,)).fetchone()
                if existing and existing[0] != expected:
                    raise ValueError(f"Dataset format conflicts with TAR member: {dataset}")
                location = (host_id, dir_id, archive_id)
                if suffix == ".bp":
                    if bp_root is None:
                        bp_root = Path(staging.enter_context(tempfile.TemporaryDirectory(prefix="campaign-tar-")))
                    replica = _register_bp(manager, archive, entries, name, dataset, location, bp_root)
                else:
                    replica = _register_member(
                        manager,
                        archive,
                        entries,
                        name,
                        "hdf5" if kind == "data" else kind,
                        dataset,
                        location,
                        name in embedded,
                    )
                if replica is None:
                    continue
                if kind != "data" and name not in embedded:
                    manager.cur.execute("DELETE FROM repfiles WHERE replicaid=?", (replica,))
                filenames = {member.name[len(name) + 1 :] if suffix == ".bp" else "" for member in entries}
                for (filename,) in manager.cur.execute(
                    "SELECT filename FROM archiveidx WHERE archiveid=? AND replicaid=?", (archive_id, replica)
                ).fetchall():
                    if filename not in filenames:
                        manager.cur.execute(
                            "DELETE FROM archiveidx WHERE archiveid=? AND replicaid=? AND filename=?",
                            (archive_id, replica, filename),
                        )
                for member in entries:
                    relative = member.name[len(name) + 1 :] if suffix == ".bp" else ""
                    manager.cur.execute(
                        "INSERT INTO archiveidx (archiveid, replicaid, filename, offset, offset_data, size) "
                        "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(archiveid, replicaid, filename) "
                        "DO UPDATE SET offset=excluded.offset, "
                        "offset_data=excluded.offset_data, size=excluded.size",
                        (archive_id, replica, relative, member.offset, member.offset_data, member.size),
                    )
