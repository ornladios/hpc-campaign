"""Persistent publication mode for ACA 0.8 archives without merge history."""

import sqlite3


def history_enabled(con: sqlite3.Connection) -> bool:
    """Older archives have no mode marker and retain their existing behavior."""
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='campaign_mode'").fetchone():
        return True
    rows = con.execute("SELECT id, mode FROM campaign_mode").fetchall()
    if len(rows) != 1 or tuple(rows[0]) != (1, "publication"):
        raise ValueError("Invalid campaign publication mode marker")
    return False


def create_publication_mode(con: sqlite3.Connection) -> None:
    """Mark a newly created archive; this does not convert existing history."""
    con.execute(
        "CREATE TABLE campaign_mode (id INTEGER PRIMARY KEY CHECK(id=1), mode TEXT NOT NULL CHECK(mode='publication'))"
    )
    con.execute("INSERT INTO campaign_mode VALUES (1, 'publication')")
