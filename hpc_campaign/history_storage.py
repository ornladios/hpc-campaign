"""Normalized, lossless physical storage for portable ACA history.

The records returned to the merge algorithm retain their portable meaning.
All writes use the caller's transaction, including dictionary allocation.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from typing import Any

import zstandard

HISTORY_COLUMNS = (
    "uuid writer sequence transaction_uuid timestamp_ns kind object_key entity_uuid "
    "action before_value after_value parents"
).split()
DICTIONARY_TABLES = ("history_kind", "history_action", "history_transaction", "history_path", "history_role")
BLOCK_TABLES = ("history_tail", "history_block", "history_tail_state")
HISTORY_PROTOCOL = 3
BLOCK_BYTES = 1024 * 1024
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
        """Create blocked history without committing the enclosing transaction."""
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
            "CREATE TABLE history_block (id INTEGER PRIMARY KEY, codec TEXT NOT NULL CHECK(codec='zstd'), "
            "version INTEGER NOT NULL CHECK(version=1), raw_size INTEGER NOT NULL CHECK(raw_size>0), "
            "row_count INTEGER NOT NULL CHECK(row_count>0), sha256 BLOB NOT NULL CHECK(length(sha256)=32), "
            "data BLOB NOT NULL)",
            "CREATE TABLE change_log (opid INTEGER PRIMARY KEY, uuid BLOB NOT NULL UNIQUE CHECK(length(uuid)=16), "
            "block_id INTEGER REFERENCES history_block(id), block_position INTEGER, "
            "CHECK((block_id IS NULL AND block_position IS NULL) OR "
            "(block_id IS NOT NULL AND block_position IS NOT NULL AND block_position>=0)))",
            "CREATE TABLE history_tail (opid INTEGER PRIMARY KEY REFERENCES change_log(opid), "
            "transaction_id INTEGER NOT NULL REFERENCES history_transaction(id), sequence INTEGER NOT NULL, "
            "timestamp_ns INTEGER NOT NULL, entity_id INTEGER NOT NULL REFERENCES entity_identity(entityid), "
            "object_key TEXT, action INTEGER NOT NULL REFERENCES history_action(id), "
            "before_value TEXT NOT NULL, after_value TEXT NOT NULL, "
            "parents BLOB NOT NULL CHECK(length(parents)%16=0))",
            "CREATE TABLE history_tail_state (singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
            "byte_count INTEGER NOT NULL CHECK(byte_count>=0))",
            "CREATE TABLE merge_head (uuid BLOB PRIMARY KEY CHECK(length(uuid)=16)) WITHOUT ROWID",
        )
        for statement in statements:
            self.con.execute(statement)
        for code, action in enumerate(ACTIONS):
            self.con.execute("INSERT OR IGNORE INTO history_action VALUES (?,?)", (code, action))
        self.con.execute("INSERT INTO history_tail_state VALUES (1,0)")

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
        row = self.con.execute(
            "SELECT e.uuid FROM entity_identity e JOIN history_kind k ON k.id=e.kind "
            "WHERE k.name=? AND e.local_id=? AND e.active=1",
            (kind, local_id),
        ).fetchone()
        if row is None and retired:
            row = self.con.execute(
                "SELECT e.uuid FROM entity_identity e JOIN history_kind k ON k.id=e.kind "
                "WHERE k.name=? AND e.local_id=? ORDER BY e.entityid DESC LIMIT 1",
                (kind, local_id),
            ).fetchone()
        return uuid_text(row[0]) if row else None

    def put_identity(self, kind: str, local_id: int | None, entity_uuid: str, *, active: bool = True) -> int | None:
        values = (self.kind_id(kind), local_id, uuid_bytes(entity_uuid))
        if not active:
            self.con.execute(
                "INSERT OR IGNORE INTO entity_identity(kind,local_id,uuid,active) VALUES (?, ?, ?, 0)", values
            )
        else:
            return self.con.execute(
                "INSERT INTO entity_identity(kind,local_id,uuid,active) VALUES (?, ?, ?, 1) "
                "ON CONFLICT(kind,uuid) DO UPDATE SET local_id=excluded.local_id, active=1 RETURNING entityid",
                values,
            ).fetchone()[0]
        return None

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
        if text == "null":
            return text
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

    def append(self, operation: dict, *, entity_id: int | None = None) -> None:
        """Append an operation; capture can reuse its just-inserted identity ID.

        A None sequence uses the allocated operation ID, preserving capture's
        local ordering without an extra max(rowid) query. No allocation state
        is cached outside SQLite, so statement and savepoint rollback are safe.
        """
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
        if entity_id is None:
            entity = self.con.execute(
                "SELECT e.entityid FROM entity_identity e JOIN history_kind k ON k.id=e.kind "
                "WHERE k.name=? AND e.uuid=?",
                (operation["kind"], uuid_bytes(operation["entity_uuid"])),
            ).fetchone()
            if entity is None:
                raise ValueError("Missing operation entity identity")
            entity_id = entity[0]
        object_key = operation["object_key"]
        if object_key == operation["entity_uuid"]:
            object_key = None
        opid = self.con.execute(
            "INSERT INTO change_log(uuid) VALUES (?) RETURNING opid", (uuid_bytes(operation["uuid"]),)
        ).fetchone()[0]
        values = (
            opid,
            tx_id,
            opid if operation["sequence"] is None else operation["sequence"],
            operation["timestamp_ns"],
            entity_id,
            object_key,
            ACTIONS.index(operation["action"]),
            self.encode_value(operation["before_value"]),
            self.encode_value(operation["after_value"]),
            b"".join(uuid_bytes(p) for p in json.loads(operation["parents"])),
        )
        self.con.execute("INSERT INTO history_tail VALUES (?,?,?,?,?,?,?,?,?,?)", values)
        size = len(canonical(self._pack_row(values)).encode("utf-8")) + 1
        total = self.con.execute(
            "UPDATE history_tail_state SET byte_count=byte_count+? WHERE singleton=1 RETURNING byte_count", (size,)
        ).fetchone()[0]
        if total >= BLOCK_BYTES:
            # Capture runs inside an application SQL statement: its rollback protects
            # all writes here. Merge/baseline callers own an enclosing transaction.
            self._seal()

    @staticmethod
    def _pack_row(row: tuple) -> list:
        return [*row[:-1], row[-1].hex()]

    def seal(self) -> None:
        """Seal a partial tail atomically, without committing the caller's transaction."""
        self.con.execute("SAVEPOINT aca_history_seal")
        try:
            self._seal()
            self.con.execute("RELEASE aca_history_seal")
        except BaseException:
            self.con.execute("ROLLBACK TO aca_history_seal")
            self.con.execute("RELEASE aca_history_seal")
            raise

    def _seal(self) -> None:
        rows = self.con.execute("SELECT * FROM history_tail ORDER BY opid").fetchall()
        if not rows:
            return
        raw = canonical([self._pack_row(tuple(row)) for row in rows]).encode("utf-8")
        data = zstandard.ZstdCompressor(level=3, write_checksum=True).compress(raw)
        block = self.con.execute(
            "INSERT INTO history_block(codec,version,raw_size,row_count,sha256,data) "
            "VALUES ('zstd',1,?,?,?,?) RETURNING id",
            (len(raw), len(rows), hashlib.sha256(raw).digest(), data),
        ).fetchone()[0]
        self.con.executemany(
            "UPDATE change_log SET block_id=?,block_position=? WHERE opid=?",
            [(block, position, row[0]) for position, row in enumerate(rows)],
        )
        self.con.execute("DELETE FROM history_tail")
        self.con.execute("UPDATE history_tail_state SET byte_count=0 WHERE singleton=1")

    def clear(self) -> None:
        """Remove operations and blocks in a caller-owned replay transaction."""
        for table in ("history_tail", "change_log", "history_block"):
            self.con.execute(f"DELETE FROM {table}")
        self.con.execute("UPDATE history_tail_state SET byte_count=0 WHERE singleton=1")

    # pylint: disable=too-many-locals
    def _stored_rows(self):
        index = {
            r[0]: tuple(r[1:]) for r in self.con.execute("SELECT opid,uuid,block_id,block_position FROM change_log")
        }
        seen = set()
        for block_id, codec, version, raw_size, count, digest, data in self.con.execute(
            "SELECT * FROM history_block ORDER BY id"
        ):
            if codec != "zstd" or version != 1:
                raise ValueError("Unsupported history block encoding")
            try:
                raw = zstandard.ZstdDecompressor().decompress(data, max_output_size=raw_size)
            except zstandard.ZstdError as exc:
                raise ValueError("Invalid compressed history block") from exc
            if len(raw) != raw_size or hashlib.sha256(raw).digest() != digest:
                raise ValueError("History block digest or size mismatch")
            rows = json.loads(raw)
            if not isinstance(rows, list) or len(rows) != count:
                raise ValueError("History block row count mismatch")
            for position, row in enumerate(rows):
                if not isinstance(row, list) or len(row) != 10:
                    raise ValueError("Invalid history block row")
                opid = row[0]
                op_uuid, owner, ordinal = index[opid]
                if opid in seen or (owner, ordinal) != (block_id, position):
                    raise ValueError("History block operation index mismatch")
                seen.add(opid)
                yield (opid, op_uuid, *row[1:-1], bytes.fromhex(row[-1]))
        tail_bytes = 0
        for row in self.con.execute("SELECT * FROM history_tail ORDER BY opid"):
            opid = row[0]
            op_uuid, owner, ordinal = index[opid]
            if opid in seen or owner is not None or ordinal is not None:
                raise ValueError("History tail operation index mismatch")
            seen.add(opid)
            tail_bytes += len(canonical(self._pack_row(tuple(row))).encode("utf-8")) + 1
            yield (opid, op_uuid, *tuple(row)[1:])
        if seen != index.keys():
            raise ValueError("Missing history operation payload")
        if tail_bytes != self.con.execute("SELECT byte_count FROM history_tail_state WHERE singleton=1").fetchone()[0]:
            raise ValueError("History tail byte count mismatch")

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
        for r in self._stored_rows():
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
