"""Synthetic Globus TAR catalogue helpers; no external collection is required."""

import csv
import os
import re
import tarfile
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, unquote, urlsplit
from uuid import UUID

from hpc_campaign import Manager, globus


def read_globus_info(path: Path) -> tuple[str, str, str, str]:
    """Read the collection UUID and HTTPS TAR URL from the supplied info file."""
    urls = re.findall(r"https://[^\s]+", path.read_text())
    collection = next(
        (parse_qs(urlsplit(url).query)["origin_id"][0] for url in urls if "origin_id" in parse_qs(urlsplit(url).query)),
        None,
    )
    tar_url = next((urlsplit(url) for url in urls if urlsplit(url).path.endswith(".tar")), None)
    if collection is None or tar_url is None:
        raise ValueError("Info file must contain a Globus origin_id and an HTTPS .tar URL")
    origin = globus.https_origin(f"{tar_url.scheme}://{tar_url.netloc}")
    if tar_url.query or tar_url.fragment:
        raise ValueError("The TAR URL must not contain a query or fragment")
    remote = PurePosixPath(unquote(tar_url.path))
    return str(UUID(collection)), origin, str(remote.parent), remote.name


@contextmanager
def working_directory(path):
    previous = Path.cwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(previous)


def create_campaign(tar_path: Path, index_path: Path, info_path: Path, output: Path) -> None:
    """Embed local metadata, register remote offsets, and retire local replicas."""
    tar_path, index_path, info_path, output = (path.resolve() for path in (tar_path, index_path, info_path, output))
    if output.exists():
        raise FileExistsError(f"Refusing to overwrite {output}")
    collection, _origin, directory, tar_name = read_globus_info(info_path)
    # Check that the supplied index describes exactly this uncompressed TAR.
    with index_path.open(newline="") as file:
        indexed = {row[4]: (int(row[2]), int(row[3])) for row in csv.reader(file) if int(row[0]) == 0}
    with tarfile.open(tar_path, "r:") as archive, TemporaryDirectory(dir=output.parent) as temporary:
        members = archive.getmembers()
        if any(not (member.isfile() or member.isdir()) for member in members):
            raise ValueError("Only regular files and directories are supported")
        actual = {member.name: (member.offset_data, member.size) for member in members if member.isfile()}
        if indexed != actual:
            raise ValueError("TAR index offsets or sizes do not match the local TAR")
        root = Path(temporary)
        extracted = root / "data"
        extracted.mkdir()
        archive.extractall(extracted, filter="data")
        staged = root / output.name
        manager = Manager(str(staged), hostname="globus-tar-fixture")
        try:
            manager.open(create=True)
            with working_directory(extracted):
                bp_dirs = sorted({str(PurePosixPath(name).parent) for name in actual if name.endswith("/md.idx")})
                for name in bp_dirs:
                    manager.data(name)
                for name in sorted(actual):
                    if any(name.startswith(bp + "/") for bp in bp_dirs):
                        continue
                    if name.endswith((".h5", ".hdf5")):
                        manager.data(name)
                    elif name.lower().endswith((".png", ".jpg", ".jpeg")):
                        manager.image(name)
                    else:
                        manager.text(name)
                originals = [row[0] for row in manager.cur.execute("select rowid from replica where deltime=0")]
                _, _, archive_id = manager.add_archival_storage(
                    "globus", collection, directory, tarfilename=tar_name, tarfileidx=str(index_path)
                )
                missing = manager.cur.execute(
                    "select d.name from dataset d where d.deltime=0 and not exists "
                    "(select 1 from replica r join archiveidx a on a.replicaid=r.rowid "
                    "where r.datasetid=d.rowid and r.archiveid=? and r.deltime=0)",
                    (archive_id,),
                ).fetchall()
                if missing:
                    raise ValueError(f"No TAR offsets registered for: {[row[0] for row in missing]}")
                for replica_id in originals:
                    manager.delete_replica(replica_id)
        finally:
            manager.close()
        # Publish the complete ACA without overwriting a concurrently created file.
        os.link(staged, output)
    print(f"Created {output}")
