"""Normalized, lossless physical storage for portable ACA history.

The records returned to the merge algorithm retain their portable meaning.
All writes use the caller's transaction, including dictionary allocation.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from typing import Any

HISTORY_COLUMNS = (
    "uuid writer sequence transaction_uuid timestamp_ns kind object_key entity_uuid "
    "action before_value after_value parents"
).split()
DICTIONARY_TABLES = ("history_kind", "history_action", "history_transaction", "history_path", "history_role")
ACTIONS = ("baseline", "insert", "update", "delete")


def canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def uuid_bytes(value: str) -> bytes:
    return uuid.UUID(value).bytes


def uuid_text(value: bytes) -> str:
    return str(uuid.UUID(bytes=value))


class HistoryStorage:
    """Translate local dictionaries and binary UUIDs at the storage boundary."""

    def __init__(self, con: sqlite3.Connection):
        self.con = con

    def create(self) -> None:
        """Create protocol 2 tables without committing the enclosing transaction."""
        statements = (
            "CREATE TABLE history_kind (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
            "CREATE TABLE history_action (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
            "CREATE TABLE history_transaction (id INTEGER PRIMARY KEY, uuid BLOB NOT NULL UNIQUE "
            "CHECK(length(uuid)=16), writer BLOB CHECK(writer IS NULL OR length(writer)=16))",
            "CREATE TABLE history_path (id INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE)",
            "CREATE TABLE history_role (id INTEGER PRIMARY KEY, value TEXT NOT NULL, "
            "uses_stem INTEGER NOT NULL CHECK(uses_stem IN (0,1)), UNIQUE(value, uses_stem))",
            "CREATE TABLE entity_identity (entityid INTEGER PRIMARY KEY, kind INTEGER NOT NULL "
            "REFERENCES history_kind(id), local_id INTEGER, uuid BLOB NOT NULL CHECK(length(uuid)=16), "
            "active INTEGER NOT NULL CHECK(active IN (0,1)), UNIQUE(kind, uuid))",
            "CREATE UNIQUE INDEX entity_active ON entity_identity(kind, local_id) WHERE active=1",
            "CREATE TABLE change_log (opid INTEGER PRIMARY KEY, uuid BLOB NOT NULL UNIQUE CHECK(length(uuid)=16), "
            "transaction_id INTEGER NOT NULL REFERENCES history_transaction(id), sequence INTEGER NOT NULL, "
            "timestamp_ns INTEGER NOT NULL, entity_id INTEGER NOT NULL REFERENCES entity_identity(entityid), "
            "object_key TEXT, action INTEGER NOT NULL REFERENCES history_action(id), "
            "before_value TEXT NOT NULL, after_value TEXT NOT NULL, "
            "parents BLOB NOT NULL CHECK(length(parents)%16=0))",
            "CREATE TABLE merge_head (uuid BLOB PRIMARY KEY CHECK(length(uuid)=16)) WITHOUT ROWID",
        )
        for statement in statements:
            self.con.execute(statement)
        for code, action in enumerate(ACTIONS):
            self.con.execute("INSERT OR IGNORE INTO history_action VALUES (?,?)", (code, action))

    def kind_id(self, kind: str) -> int:
        row = self.con.execute("SELECT id FROM history_kind WHERE name=?", (kind,)).fetchone()
        if row is None:
            row = self.con.execute("INSERT INTO history_kind(name) VALUES (?) RETURNING id", (kind,)).fetchone()
        return int(row[0])

    def identities(self, *, active_only: bool = False) -> list[tuple]:
        query = "SELECT k.name,e.local_id,e.uuid,e.active FROM entity_identity e JOIN history_kind k ON k.id=e.kind"
        rows = self.con.execute(query + (" WHERE active=1" if active_only else "")).fetchall()
        return [(r[0], r[1], uuid_text(r[2]), r[3]) for r in rows]

    def identity(self, kind: str, local_id: int, *, retired: bool = False) -> str | None:
        kind_row = self.con.execute("SELECT id FROM history_kind WHERE name=?", (kind,)).fetchone()
        if kind_row is None:
            return None
        row = self.con.execute(
            "SELECT uuid FROM entity_identity WHERE kind=? AND local_id=? AND active=1", (kind_row[0], local_id)
        ).fetchone()
        if row is None and retired:
            row = self.con.execute(
                "SELECT uuid FROM entity_identity WHERE kind=? AND local_id=? ORDER BY entityid DESC LIMIT 1",
                (kind_row[0], local_id),
            ).fetchone()
        return uuid_text(row[0]) if row else None

    def put_identity(self, kind: str, local_id: int | None, entity_uuid: str, *, active: bool = True) -> None:
        values = (self.kind_id(kind), local_id, uuid_bytes(entity_uuid))
        if not active:
            self.con.execute(
                "INSERT OR IGNORE INTO entity_identity(kind,local_id,uuid,active) VALUES (?, ?, ?, 0)", values
            )
        else:
            self.con.execute(
                "INSERT INTO entity_identity(kind,local_id,uuid,active) VALUES (?, ?, ?, 1) "
                "ON CONFLICT(kind,uuid) DO UPDATE SET local_id=excluded.local_id, active=1",
                values,
            )

    def retire(self, kind: str, entity_uuid: str) -> None:
        self.con.execute(
            "UPDATE entity_identity SET active=0 WHERE kind=? AND uuid=?", (self.kind_id(kind), uuid_bytes(entity_uuid))
        )

    def local_id(self, kind: str, entity_uuid: str) -> int | None:
        row = self.con.execute(
            "SELECT local_id FROM entity_identity WHERE kind=? AND uuid=?",
            (self.kind_id(kind), uuid_bytes(entity_uuid)),
        ).fetchone()
        return row[0] if row else None

    def next_local_id(self, kind: str) -> int:
        return int(
            self.con.execute(
                "SELECT coalesce(max(local_id),0)+1 FROM entity_identity WHERE kind=?", (self.kind_id(kind),)
            ).fetchone()[0]
        )

    def heads(self) -> list[str]:
        return [uuid_text(r[0]) for r in self.con.execute("SELECT uuid FROM merge_head")]

    def set_heads(self, heads: list[str]) -> None:
        self.con.execute("DELETE FROM merge_head")
        self.con.executemany("INSERT INTO merge_head VALUES (?)", [(uuid_bytes(h),) for h in heads])

    def encode_value(self, text: str) -> str:
        values = json.loads(text)
        if not isinstance(values, dict) or not isinstance(values.get("name"), str):
            return text
        prefix, sep, name = values["name"].rpartition("/")
        prefix += sep
        stem = prefix.rstrip("/").rsplit("/", 1)[-1]
        uses_stem = bool(stem and name.startswith(stem + "."))
        role = name[len(stem) :] if uses_stem else name
        row = self.con.execute("SELECT id FROM history_path WHERE value=?", (prefix,)).fetchone()
        if row is None:
            row = self.con.execute("INSERT INTO history_path(value) VALUES (?) RETURNING id", (prefix,)).fetchone()
        path_id = row[0]
        row = self.con.execute(
            "SELECT id FROM history_role WHERE value=? AND uses_stem=?", (role, uses_stem)
        ).fetchone()
        if row is None:
            row = self.con.execute(
                "INSERT INTO history_role(value,uses_stem) VALUES (?,?) RETURNING id", (role, uses_stem)
            ).fetchone()
        values["name"] = [path_id, row[0]]
        return canonical(values)

    def decode_value(self, text: str, paths: dict | None = None, roles: dict | None = None) -> str:
        values = json.loads(text)
        if not isinstance(values, dict) or not isinstance(values.get("name"), list):
            return text
        path_id, role_id = values["name"]
        if paths is None:
            row = self.con.execute("SELECT value FROM history_path WHERE id=?", (path_id,)).fetchone()
            if row is None:
                raise ValueError("Missing history path")
            prefix = row[0]
        else:
            prefix = paths[path_id]
        if roles is None:
            row = self.con.execute("SELECT value,uses_stem FROM history_role WHERE id=?", (role_id,)).fetchone()
            if row is None:
                raise ValueError("Missing history role")
            role, uses_stem = row
        else:
            role, uses_stem = roles[role_id]
        stem = prefix.rstrip("/").rsplit("/", 1)[-1] if uses_stem else ""
        values["name"] = prefix + stem + role
        return canonical(values)

    @staticmethod
    def decode_parents(value: bytes) -> str:
        if len(value) % 16:
            raise ValueError("Invalid packed parent UUIDs")
        return canonical([uuid_text(value[n : n + 16]) for n in range(0, len(value), 16)])

    def append(self, operation: dict) -> None:
        tx_uuid = uuid_bytes(operation["transaction_uuid"])
        writer = None if operation["writer"] == "baseline" else uuid_bytes(operation["writer"])
        row = self.con.execute("SELECT id,writer FROM history_transaction WHERE uuid=?", (tx_uuid,)).fetchone()
        if row is None:
            tx_id = self.con.execute(
                "INSERT INTO history_transaction(uuid,writer) VALUES (?,?) RETURNING id", (tx_uuid, writer)
            ).fetchone()[0]
        else:
            tx_id = row[0]
            if row[1] != writer:
                raise ValueError("Transaction UUID has inconsistent writer")
        entity = self.con.execute(
            "SELECT entityid FROM entity_identity WHERE kind=? AND uuid=?",
            (self.kind_id(operation["kind"]), uuid_bytes(operation["entity_uuid"])),
        ).fetchone()
        if entity is None:
            raise ValueError("Missing operation entity identity")
        object_key = operation["object_key"]
        if object_key == operation["entity_uuid"]:
            object_key = None
        self.con.execute(
            "INSERT INTO change_log(uuid,transaction_id,sequence,timestamp_ns,entity_id,object_key,action,"
            "before_value,after_value,parents) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                uuid_bytes(operation["uuid"]),
                tx_id,
                operation["sequence"],
                operation["timestamp_ns"],
                entity[0],
                object_key,
                ACTIONS.index(operation["action"]),
                self.encode_value(operation["before_value"]),
                self.encode_value(operation["after_value"]),
                b"".join(uuid_bytes(p) for p in json.loads(operation["parents"])),
            ),
        )

    # pylint: disable=too-many-locals
    def records(self) -> dict[str, dict]:
        entities = {
            r[0]: (r[1], uuid_text(r[2]))
            for r in self.con.execute(
                "SELECT e.entityid,k.name,e.uuid FROM entity_identity e JOIN history_kind k ON k.id=e.kind"
            )
        }
        transactions = {
            r[0]: (uuid_text(r[1]), uuid_text(r[2]) if r[2] is not None else "baseline")
            for r in self.con.execute("SELECT id,uuid,writer FROM history_transaction")
        }
        paths = dict(self.con.execute("SELECT id,value FROM history_path").fetchall())
        roles = {r[0]: (r[1], r[2]) for r in self.con.execute("SELECT id,value,uses_stem FROM history_role")}
        actions = dict(self.con.execute("SELECT id,name FROM history_action").fetchall())
        result = {}
        for r in self.con.execute("SELECT * FROM change_log ORDER BY opid"):
            _, op_uuid, tx_id, sequence, timestamp, entity_id, key, action, before, after, parents = r
            kind, entity_uuid = entities[entity_id]
            tx_uuid, writer = transactions[tx_id]
            opid = uuid_text(op_uuid)
            values = (
                opid,
                writer,
                sequence,
                tx_uuid,
                timestamp,
                kind,
                key if key is not None else entity_uuid,
                entity_uuid,
                actions[action],
                self.decode_value(before, paths, roles),
                self.decode_value(after, paths, roles),
                self.decode_parents(parents),
            )
            result[opid] = dict(zip(HISTORY_COLUMNS, values, strict=True))
        if len(result) != self.con.execute("SELECT count(*) FROM change_log").fetchone()[0]:
            raise ValueError("Invalid history operation identities")
        return result
