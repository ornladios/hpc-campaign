"""Archive compaction preserves history and caller transactions."""

import io
import tarfile

import pytest

from hpc_campaign.history_storage import HistoryStorage
from hpc_campaign.manager import Manager, main


def test_vacuum_reclaims_space_and_preserves_history(tmp_path):
    path = tmp_path / "compact.aca"
    manager = Manager(str(path), campaign_store=str(tmp_path))
    try:
        manager.open(create=True)
        before = HistoryStorage(manager.con).records()
        manager.con.execute("CREATE TABLE scratch (data BLOB)")
        manager.con.execute("INSERT INTO scratch VALUES (zeroblob(2097152))")
        manager.con.commit()
        manager.con.execute("DROP TABLE scratch")
        manager.con.commit()
        size = path.stat().st_size
        manager.vacuum()
        assert path.stat().st_size < size
        assert manager.con.execute("PRAGMA freelist_count").fetchone()[0] == 0
        assert HistoryStorage(manager.con).records() == before
        assert manager.con.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        manager.con.execute("BEGIN")
        with pytest.raises(RuntimeError, match="active transaction"):
            manager.vacuum()
        assert manager.con.in_transaction
        manager.con.rollback()
    finally:
        manager.close()
    main([str(path), "vacuum", "info"])


@pytest.mark.parametrize("compact", [True, False])
def test_tar_compaction_default_and_opt_out(tmp_path, compact):
    tar = tmp_path / "data.tar"
    with tarfile.open(tar, "w") as archive:
        member = tarfile.TarInfo("note.txt")
        member.size = 4
        archive.addfile(member, io.BytesIO(b"text"))
    manager = Manager(str(tmp_path / "tar.aca"), campaign_store=str(tmp_path))
    try:
        manager.open(create=True)
        statements = []
        manager.con.set_trace_callback(statements.append)
        if compact:
            manager.tar(tar)
        else:
            manager.tar(tar, vacuum=False)
        assert ("VACUUM" in statements) == compact
        assert manager.con.execute("SELECT count(*) FROM dataset").fetchone()[0] == 1
    finally:
        manager.close()
