"""Import datasets from seekable, uncompressed TAR storage."""

import csv
import os
import re
import shutil
import tarfile
import tempfile
import uuid
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from .manager_funcs import RecordedLocation, get_host_name, process_data, process_image, process_text_files
from .merge import ensure_text_storage
from .text_compression import BINARY_CONTAINER_SUFFIXES, TEXT_COMPRESSION_SUFFIXES, text_dataset_name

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
    with tarfile.open(path, "r:") as archive:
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
                with tempfile.TemporaryDirectory(prefix="campaign-tar-") as temporary:
                    root = Path(temporary)
                    for member in entries:
                        target = root / member.name
                        target.parent.mkdir(parents=True, exist_ok=True)
                        source = archive.extractfile(member)
                        if source is None:
                            raise ValueError(f"Cannot read TAR member: {member.name}")
                        with source, target.open("wb") as output:
                            shutil.copyfileobj(source, output)
                        os.utime(target, (member.mtime, member.mtime))
                    local = str(root / name)
                    if kind == "text" and suffix not in TEXT_COMPRESSION_SUFFIXES:
                        with open(local, "rb") as source:
                            if b"\x00" in source.read(8192):
                                continue
                    args = manager._build_command_args(  # pylint: disable=protected-access
                        kind,
                        {
                            "files": [local],
                            "file": local,
                            "name": dataset,
                            "store": name in embedded,
                            "thumbnail": None,
                        },
                    )
                    processor = {"data": process_data, "text": process_text_files, "image": process_image}[kind]
                    processor(
                        args,
                        manager.cur,
                        host_id,
                        dir_id,
                        0,
                        str(path),
                        str(path.parent),
                        recorded_location=RecordedLocation(
                            uuid.uuid3(uuid.NAMESPACE_URL, f"{path}#{name}").hex, archive_id, name
                        ),
                    )
                    row = manager.cur.execute(
                        "SELECT r.rowid FROM replica r JOIN dataset d ON d.rowid=r.datasetid "
                        "WHERE d.name=? AND r.hostid=? AND r.dirid=? AND r.archiveid=? AND r.name=?",
                        (dataset, host_id, dir_id, archive_id, name),
                    ).fetchone()
                    if row is None:
                        continue
                    replica = row[0]
                    if kind != "data" and name not in embedded:
                        manager.cur.execute("DELETE FROM repfiles WHERE replicaid=?", (replica,))
                    filenames = {member.name[len(name) + 1 :] if suffix == ".bp" else "" for member in entries}
                    for (filename,) in manager.cur.execute(
                        "SELECT filename FROM archiveidx WHERE replicaid=?", (replica,)
                    ).fetchall():
                        if filename not in filenames:
                            manager.cur.execute(
                                "DELETE FROM archiveidx WHERE replicaid=? AND filename=?", (replica, filename)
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
