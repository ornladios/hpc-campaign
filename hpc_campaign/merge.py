"""ACA 0.8 portable history, transaction capture, and conservative fork merge.

Only initialized connections can write application rows: persistent triggers call
connection-local functions, so ordinary sqlite connections fail closed.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import heapq
import json
import sqlite3
import uuid
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from time import time_ns
from typing import Any, Callable

from .campaign_mode import create_publication_mode, history_enabled
from .history_storage import BLOCK_TABLES, DICTIONARY_TABLES, HISTORY_COLUMNS, HISTORY_PROTOCOL, HistoryStorage
from .utils import get_path, set_default_args_from_config

# Dependency order; every local integer reference is declared here.
REFERENCES = {
    "key": {},
    "host": {},
    "timeseries": {},
    "directory": {"hostid": "host"},
    "dataset": {"tsid": "timeseries"},
    "archive": {"dirid": "directory"},
    "replica": {
        "datasetid": "dataset",
        "hostid": "host",
        "dirid": "directory",
        "archiveid": "archive",
        "keyid": "key",
    },
    "file": {},
    "repfiles": {"replicaid": "replica", "fileid": "file"},
    "accuracy": {"replicaid": "replica"},
    "text_storage": {"replicaid": "replica"},
    "resolution": {"replicaid": "replica"},
    "archiveidx": {"archiveid": "archive", "replicaid": "replica"},
    "scalar_field": {"datasetid": "dataset"},
    "visualization_sequence": {},
    "visualization_variable": {"visid": "visualization_sequence", "datasetid": "dataset"},
    "visualization_file": {"visid": "visualization_sequence", "datasetid": "dataset"},
    "visualization_item": {"visid": "visualization_sequence"},
    "provenance_document": {},
}
COLUMNS = {
    "key": "keyid",
    "host": "hostname longhostname modtime deltime default_protocol",
    "directory": "hostid name modtime deltime",
    "timeseries": "tsid name",
    "dataset": "name uuid modtime deltime fileformat tsid tsorder",
    "replica": "datasetid hostid dirid archiveid name modtime deltime keyid size",
    "file": "fileid name compression lenorig lencompressed modtime checksum data",
    "repfiles": "replicaid fileid",
    "accuracy": "replicaid accuracy norm relative",
    "text_storage": "replicaid compression lenorig",
    "resolution": "replicaid x y",
    "archive": "dirid tarname system notes",
    "archiveidx": "archiveid replicaid filename offset offset_data size",
    "scalar_field": "datasetid metadata",
    "visualization_sequence": "visid name vistype thumbnail_itemuuid metadata",
    "visualization_variable": "visid datasetid variable_name role",
    "visualization_file": "visid datasetid role",
    "visualization_item": "visid item_order item_type item_uuid metadata",
    "provenance_document": "uuid name format content sha256 active modtime",
}

LOCAL_KEYS = {"timeseries": "tsid", "file": "fileid", "visualization_sequence": "visid"}
RELATION_KEYS = {
    "key": ("keyid",),
    "repfiles": ("replicaid", "fileid"),
    "accuracy": ("replicaid",),
    "text_storage": ("replicaid",),
    "resolution": ("replicaid",),
    "archiveidx": ("archiveid", "replicaid", "filename"),
    "scalar_field": ("datasetid",),
    "visualization_variable": ("visid", "datasetid", "variable_name", "role"),
    "visualization_file": ("visid", "datasetid", "role"),
    "visualization_item": ("visid", "item_order"),
}


class MergeError(ValueError):
    """An unsupported, corrupt, or conflicting archive exchange."""


@dataclass(frozen=True)
class MergeResult:
    """Preview or application result. Conflicts prevent every change."""

    operations: int
    conflicts: tuple[str, ...]
    applied: bool = False


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _columns(con: sqlite3.Connection, table: str) -> list[str]:
    return [row[1] for row in con.execute(f'PRAGMA table_info("{table}")')]


def _check_schema(con: sqlite3.Connection) -> None:
    for table, columns in COLUMNS.items():
        if table in {"text_storage", "visualization_file"} and not _columns(con, table):
            continue
        if _columns(con, table) != columns.split():
            raise MergeError(f"Unsupported application schema: {table}")
    allowed = (
        set(REFERENCES)
        | set(DICTIONARY_TABLES)
        | set(BLOCK_TABLES)
        | {
            "info",
            "campaign_identity",
            "merge_meta",
            "campaign_mode",
            "entity_identity",
            "change_log",
            "merge_head",
        }
    )
    tables = {row[0] for row in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    unsupported = sorted(table for table in tables if table not in allowed and not table.startswith("sqlite_"))
    if unsupported:
        raise MergeError(f"Unsupported application tables: {', '.join(unsupported)}")


def _identity(con: sqlite3.Connection, table: str, rowid: int, *, retired: bool = False) -> str:
    value = HistoryStorage(con).identity(table, rowid, retired=retired)
    if value is None:
        raise MergeError(f"Missing identity: {table}/{rowid}")
    return value


def _portable(con: sqlite3.Connection, table: str, values: dict) -> dict:
    result = {}
    for column, value in values.items():
        if column == LOCAL_KEYS.get(table):
            continue
        target = REFERENCES[table].get(column)
        if target and value not in (None, 0):
            value = {"ref": [target, _identity(con, target, value, retired=True)]}
        elif isinstance(value, bytes):
            value = {"blob": base64.b64encode(value).decode("ascii"), "sha256": hashlib.sha256(value).hexdigest()}
        result[column] = value
    return result


def _row_key(table: str, values: dict, entity_uuid: str) -> str:
    if table in RELATION_KEYS:
        return _json([values[column] for column in RELATION_KEYS[table]])
    return entity_uuid


def initialize_connection(con: sqlite3.Connection) -> Callable[[bool], None]:  # pylint: disable=too-many-statements
    """Register mandatory capture functions on a writable connection.

    Register before writes. Reinitializing starts a fresh writer session.
    The trace hook tracks actual SQLite BEGIN and COMMIT/ROLLBACK boundaries;
    savepoints retain their transaction UUID. Identity and history writes
    themselves participate in SQLite rollback. The returned private replay
    control is for internal reconstruction only; SQL cannot disable capture.
    """
    if not history_enabled(con):
        con.set_trace_callback(None)
        con.execute("PRAGMA recursive_triggers=ON")
        return lambda enabled: None
    if con.execute("SELECT 1 FROM sqlite_master WHERE name='merge_meta'").fetchone():
        if con.execute("SELECT protocol FROM merge_meta").fetchone()[0] != HISTORY_PROTOCOL:
            raise MergeError("Unsupported merge protocol; rebuild experimental ACA 0.8 archives with current tools")
    storage = HistoryStorage(con)
    writer = str(uuid.uuid4())
    context = {"transaction": str(uuid.uuid4()), "replay": False}

    def trace(statement: str) -> None:
        first = statement.strip().upper()
        boundary = first.startswith(("BEGIN", "COMMIT", "END", "ROLLBACK")) and not first.startswith("ROLLBACK TO")
        implicit = not con.in_transaction and first.startswith(("SAVEPOINT", "INSERT", "UPDATE", "DELETE", "REPLACE"))
        if boundary or implicit:
            context["transaction"] = str(uuid.uuid4())

    # pylint: disable=too-many-locals
    def capture(table: str, action: str, rowid: int, oldid: int, *values: Any) -> int:
        if context["replay"]:
            return 0
        # Capture triggers are installed from this same supported schema.
        columns = COLUMNS[table].split()
        count = len(columns)
        before_raw = dict(zip(columns, values[:count], strict=True))
        after_raw = dict(zip(columns, values[count:], strict=True))
        if action == "update" and rowid != oldid:
            raise MergeError("Changing local row IDs is unsupported")
        entity_id = None
        if action == "insert":
            entity_uuid = str(uuid.uuid4())
            if table == "key":
                entity_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, "aca-key:" + str(after_raw["keyid"])))
            if table == "provenance_document":
                entity_uuid = str(uuid.UUID(after_raw["uuid"]))
            entity_id = storage.put_identity(table, rowid, entity_uuid)
        else:
            entity_uuid = _identity(con, table, oldid)
        before = None if action == "insert" else _portable(con, table, before_raw)
        after = None if action == "delete" else _portable(con, table, after_raw)
        if before == after:
            return 0
        key_values = after if after is not None else before
        assert key_values is not None
        key = _row_key(table, key_values, entity_uuid)
        if before is not None and after is not None and _row_key(table, before, entity_uuid) != key:
            empty = [None] * count
            capture(table, "delete", oldid, oldid, *values[:count], *empty)
            capture(table, "insert", rowid, rowid, *empty, *values[count:])
            return 0
        parents = storage.heads()
        operation = str(uuid.uuid4())
        storage.append(
            dict(
                zip(
                    HISTORY_COLUMNS,
                    (
                        operation,
                        writer,
                        None,
                        context["transaction"],
                        time_ns(),
                        table,
                        key,
                        entity_uuid,
                        action,
                        _json(before),
                        _json(after),
                        _json(parents),
                    ),
                    strict=True,
                )
            ),
            entity_id=entity_id,
        )
        storage.set_heads([operation])
        if action == "delete":
            storage.retire(table, entity_uuid)
        return 0

    con.create_function("aca_capture", -1, capture)
    con.set_trace_callback(trace)
    con.execute("PRAGMA recursive_triggers=ON")

    def replay(enabled: bool) -> None:
        context["replay"] = enabled

    return replay


def remove_history(con: sqlite3.Connection) -> None:
    """Atomically make an ACA 0.8 archive publication-only. Caller confirms first."""
    if con.in_transaction:
        raise MergeError("Commit or roll back pending edits before removing history")
    if not history_enabled(con):
        return
    _check_format(con)
    con.execute("BEGIN IMMEDIATE")
    try:
        for table in REFERENCES:
            for action in ("insert", "update", "delete"):
                con.execute(f'DROP TRIGGER IF EXISTS "aca_{table}_{action}"')
        for table in (
            "history_tail",
            "change_log",
            "history_block",
            "history_tail_state",
            "merge_head",
            "entity_identity",
            *DICTIONARY_TABLES,
            "merge_meta",
        ):
            con.execute(f'DROP TABLE "{table}"')
        create_publication_mode(con)
        con.commit()
    except BaseException:
        con.rollback()
        raise
    initialize_connection(con)


def install_history(con: sqlite3.Connection) -> None:
    """Allocate a baseline and triggers. Caller owns the migration transaction."""
    if not history_enabled(con):
        raise MergeError("History is disabled for this publication archive; merging is unavailable")
    if con.execute("SELECT 1 FROM sqlite_master WHERE name='merge_meta'").fetchone():
        return
    _check_schema(con)
    initialize_connection(con)
    con.execute("CREATE TABLE merge_meta (baseline TEXT PRIMARY KEY, protocol INTEGER NOT NULL)")
    con.execute("INSERT INTO merge_meta VALUES (?, ?)", (str(uuid.uuid4()), HISTORY_PROTOCOL))
    storage = HistoryStorage(con)
    storage.create()
    # Allocate every identity before encoding references, including forward refs.
    for table in REFERENCES:
        if table in {"text_storage", "visualization_file"} and not _columns(con, table):
            continue
        for row in con.execute(f'SELECT rowid, * FROM "{table}"').fetchall():
            entity_uuid = str(uuid.uuid4())
            if table == "key":
                entity_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, "aca-key:" + str(row[1])))
            if table == "provenance_document":
                entity_uuid = str(uuid.UUID(row[1]))
            storage.put_identity(table, row[0], entity_uuid)
    for table in REFERENCES:
        if table in {"text_storage", "visualization_file"} and not _columns(con, table):
            continue
        columns = _columns(con, table)
        for row in con.execute(f'SELECT rowid, * FROM "{table}"').fetchall():
            entity_uuid = _identity(con, table, row[0])
            values = _portable(con, table, dict(zip(columns, tuple(row)[1:], strict=True)))
            operation = str(uuid.uuid4())
            parents = storage.heads()
            storage.append(
                dict(
                    zip(
                        HISTORY_COLUMNS,
                        (
                            operation,
                            "baseline",
                            0,
                            con.execute("SELECT baseline FROM merge_meta").fetchone()[0],
                            time_ns(),
                            table,
                            _row_key(table, values, entity_uuid),
                            entity_uuid,
                            "baseline",
                            "null",
                            _json(values),
                            _json(parents),
                        ),
                        strict=True,
                    )
                )
            )
            storage.set_heads([operation])
        old = ",".join(f'OLD."{c}"' for c in columns)
        new = ",".join(f'NEW."{c}"' for c in columns)
        nulls = ",".join("NULL" for _ in columns)
        for action in ("insert", "update", "delete"):
            args = {
                "insert": f"NEW.rowid, NEW.rowid, {nulls}, {new}",
                "update": f"NEW.rowid, OLD.rowid, {old}, {new}",
                "delete": f"OLD.rowid, OLD.rowid, {old}, {nulls}",
            }[action]
            con.execute(
                f'CREATE TRIGGER "aca_{table}_{action}" AFTER {action} ON "{table}" '
                f"BEGIN SELECT aca_capture('{table}', '{action}', {args}); END"
            )

    previous_factory = con.row_factory
    try:
        con.row_factory = sqlite3.Row
        _verify_snapshot(con, _history(con))
    finally:
        con.row_factory = previous_factory


def _decode_blob(value: dict) -> bytes:
    payload = base64.b64decode(value["blob"], validate=True)
    if hashlib.sha256(payload).hexdigest() != value["sha256"]:
        raise MergeError("History BLOB digest mismatch")
    return payload


def _history(con: sqlite3.Connection) -> dict[str, dict]:
    try:
        history = HistoryStorage(con).records()
    except (KeyError, TypeError, ValueError, sqlite3.Error) as exc:
        raise MergeError(f"Invalid history storage: {exc}") from exc
    for operation in history.values():
        if operation["kind"] not in REFERENCES:
            raise MergeError("Unknown operation table")
        for field in ("before_value", "after_value"):
            values = json.loads(operation[field])
            if values:
                for value in values.values():
                    if isinstance(value, dict) and "blob" in value:
                        _decode_blob(value)
    return history


def _state(history: dict[str, dict]) -> dict[tuple[str, str], dict]:
    """Reconstruct state in causal order, breaking ties by operation UUID."""
    children: dict[str, list[str]] = {opid: [] for opid in history}
    remaining = {}
    for opid, operation in history.items():
        parents = set(json.loads(operation["parents"]))
        if missing := {parent for parent in parents if parent not in history}:
            raise MergeError(f"Missing parent in causal history: {sorted(missing)}")
        remaining[opid] = len(parents)
        for parent in parents:
            children[parent].append(opid)
    ready = [opid for opid, count in remaining.items() if count == 0]
    heapq.heapify(ready)
    state = {}
    visited = 0
    while ready:
        opid = heapq.heappop(ready)
        operation = history[opid]
        state[(operation["kind"], operation["object_key"])] = operation
        visited += 1
        for child in children[opid]:
            remaining[child] -= 1
            if remaining[child] == 0:
                heapq.heappush(ready, child)
    if visited != len(history):
        raise MergeError("Cycle in causal history")
    return state


def _ancestors(history: dict[str, dict], opid: str) -> set[str]:
    result: set[str] = set()
    pending = [opid]
    while pending:
        current = pending.pop()
        if current not in result:
            result.add(current)
            pending.extend(json.loads(history[current]["parents"]))
    return result


def _groups(operation: dict) -> set[str]:
    table = operation["kind"]
    groups = {f"{table}/{operation['object_key']}"}
    for field in ("before_value", "after_value"):
        values = json.loads(operation[field])
        if values is None:
            continue
        if table == "provenance_document":
            groups.add("active provenance graph")
        if table == "timeseries" or (table == "dataset" and values.get("tsid") not in (None, 0)):
            groups.add("time-series membership and order")
        if table.startswith("visualization_"):
            parent = values.get("visid", operation["entity_uuid"])
            if isinstance(parent, dict):
                parent = parent["ref"][1]
            groups.add("visualization/" + _json(parent))
    return groups


def _validate(con: sqlite3.Connection) -> None:
    for table, references in REFERENCES.items():
        if table in {"text_storage", "visualization_file"} and not _columns(con, table):
            continue
        for row in con.execute(f'SELECT rowid, * FROM "{table}"').fetchall():
            _identity(con, table, row[0])
            raw = dict(zip(_columns(con, table), tuple(row)[1:], strict=True))
            for column, target in references.items():
                if raw[column] not in (None, 0):
                    _identity(con, target, raw[column])
            values = _portable(con, table, dict(zip(_columns(con, table), tuple(row)[1:], strict=True)))
            if table == "dataset" and values.get("tsid") not in (None, 0):
                duplicate = con.execute(
                    "SELECT count(*) FROM dataset WHERE tsid=? AND tsorder=?", (row[6], row[7])
                ).fetchone()[0]
                if duplicate > 1:
                    raise MergeError("Duplicate time-series position")
    # Existing storage validation checks exact hashes, UUIDs, and the combined graph.
    from .prov_store import ProvStore  # pylint: disable=import-outside-toplevel

    previous_factory = con.row_factory
    try:
        con.row_factory = sqlite3.Row
        store = ProvStore(con)
        for document in store.documents():
            store.document(document.document_id)
        store._validate_active_graph()  # pylint: disable=protected-access
    finally:
        con.row_factory = previous_factory


def _verify_snapshot(con: sqlite3.Connection, history: dict[str, dict]) -> None:
    """Detect unlogged changes or incomplete snapshots before planning a merge."""
    expected = {
        key: json.loads(operation["after_value"])
        for key, operation in _state(history).items()
        if operation["after_value"] != "null"
    }
    actual = {}
    for table in REFERENCES:
        if table in {"text_storage", "visualization_file"} and not _columns(con, table):
            continue
        columns = _columns(con, table)
        for row in con.execute(f'SELECT rowid, * FROM "{table}"').fetchall():
            values = _portable(con, table, dict(zip(columns, tuple(row)[1:], strict=True)))
            key = _row_key(table, values, _identity(con, table, row[0]))
            actual[(table, key)] = values
    if actual != expected:
        raise MergeError("Live application state differs from captured history")
    _validate(con)


def _check_format(con: sqlite3.Connection) -> tuple:
    if not history_enabled(con):
        raise MergeError("History is disabled for this publication archive; merging is unavailable")
    try:
        if con.execute("SELECT version FROM info WHERE id='ACA'").fetchone()[0] != "0.8":
            raise MergeError("Merge requires ACA 0.8; upgrade once before copying")
        meta = tuple(con.execute("SELECT baseline, protocol FROM merge_meta").fetchone())
        campaign = con.execute("SELECT uuid FROM campaign_identity").fetchone()[0]
        if meta[1] != HISTORY_PROTOCOL:
            raise MergeError("Unsupported merge protocol; rebuild experimental ACA 0.8 archives with current tools")
        _check_schema(con)
        return campaign, meta
    except (sqlite3.Error, TypeError, IndexError) as exc:
        raise MergeError("Missing or invalid ACA 0.8 merge storage") from exc


# pylint: disable=too-many-locals,too-many-nested-blocks
def _apply_state(con: sqlite3.Connection, chosen: dict[tuple[str, str], dict]) -> None:
    """Materialize the combined final state with dependency-aware UUID remapping."""
    replay = initialize_connection(con)
    storage = HistoryStorage(con)
    replay(True)
    try:
        live_entities = {(op["kind"], op["entity_uuid"]) for op in chosen.values() if op["after_value"] != "null"}
        # Reserve surviving active IDs before considering any retired mapping.
        mapping: dict[tuple[str, str], int] = {
            (kind, entity_uuid): local_id
            for kind, local_id, entity_uuid, _ in storage.identities(active_only=True)
            if (kind, entity_uuid) in live_entities
        }
        for table in reversed(REFERENCES):
            if table in {"text_storage", "visualization_file"} and not _columns(con, table):
                continue
            con.execute(f'DELETE FROM "{table}"')
        con.execute("UPDATE entity_identity SET active=0")
        for table in REFERENCES:
            if table in {"text_storage", "visualization_file"} and not _columns(con, table):
                continue
            claimed = {local_id for (kind, _), local_id in mapping.items() if kind == table}
            operations = [op for (kind, _), op in chosen.items() if kind == table and op["after_value"] != "null"]
            for operation in operations:
                values = json.loads(operation["after_value"])
                for column, value in values.items():
                    if isinstance(value, dict):
                        if "ref" in value:
                            try:
                                values[column] = mapping[tuple(value["ref"])]
                            except KeyError as exc:
                                raise MergeError(f"Dangling reference in {table}.{column}") from exc
                        elif "blob" in value:
                            values[column] = _decode_blob(value)
                entity_uuid = operation["entity_uuid"]
                existing = storage.local_id(table, entity_uuid)
                rowid = mapping.get((table, entity_uuid))
                if rowid is None:
                    # Reuse a retired ID only if no chosen entity claims it.
                    rowid = existing
                    if rowid is None or rowid in claimed:
                        rowid = storage.next_local_id(table)
                claimed.add(rowid)
                columns = ["rowid", *values]
                marks = ",".join("?" for _ in columns)
                quoted = ",".join(f'"{column}"' for column in columns)
                con.execute(f'INSERT INTO "{table}" ({quoted}) VALUES ({marks})', [rowid, *values.values()])
                storage.put_identity(table, rowid, entity_uuid)
                mapping[(table, entity_uuid)] = rowid
        _validate(con)
    finally:
        replay(False)


# pylint: disable=too-many-statements
def merge_archive(destination: sqlite3.Connection, source: str | Path, *, apply: bool = False) -> MergeResult:
    """Preview or atomically apply a compatible fork. Source is always read-only.

    Preview rehearses replay in a private in-memory SQLite backup, including
    unique constraints, reference checks and provenance validation.
    """
    if destination.in_transaction:
        raise MergeError("Commit or roll back pending edits before merging")
    source_uri = Path(source).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(source_uri, uri=True)) as origin:
        origin.row_factory = sqlite3.Row
        origin.execute("BEGIN")
        destination.execute("BEGIN IMMEDIATE" if apply else "BEGIN")
        try:
            result = _merge_snapshot(destination, origin, apply=apply)
            if not result.conflicts:
                destination.commit()
            return result
        finally:
            if destination.in_transaction:
                destination.rollback()


# pylint: disable=too-many-statements,too-many-locals
def _merge_snapshot(destination: sqlite3.Connection, origin: sqlite3.Connection, *, apply: bool) -> MergeResult:
    """Merge open snapshots inside a caller-owned transaction."""
    if _check_format(destination) != _check_format(origin):
        raise MergeError("Campaign identity or baseline differs; upgrade once before copying")
    if _columns(origin, "text_storage"):
        ensure_text_storage(destination)
    if _columns(origin, "visualization_file"):
        ensure_visualization_file(destination)
    for table in REFERENCES:
        if table in {"text_storage", "visualization_file"} and not _columns(origin, table):
            continue
        if _columns(destination, table) != _columns(origin, table):
            raise MergeError(f"Incompatible schema: {table}")
    local, remote = _history(destination), _history(origin)
    _verify_snapshot(destination, local)
    _verify_snapshot(origin, remote)
    for opid in local.keys() & remote.keys():
        if local[opid] != remote[opid]:
            raise MergeError("Operation UUID has inconsistent contents")
    incoming = {key: value for key, value in remote.items() if key not in local}
    local_only = {key: value for key, value in local.items() if key not in remote}
    combined = {**local, **incoming}
    local_state, remote_state = _state(local), _state(remote)
    _state(combined)
    chosen = dict(local_state)
    conflicts = set()
    for key, operation in remote_state.items():
        previous = chosen.get(key)
        if previous is not None and previous["uuid"] == operation["uuid"]:
            # Shared operations already passed content equality checks. Walking
            # their ancestry individually makes large, mostly shared forks quadratic.
            continue
        if previous is None or previous["uuid"] in _ancestors(combined, operation["uuid"]):
            chosen[key] = operation
        elif operation["uuid"] not in _ancestors(combined, previous["uuid"]):
            if previous["after_value"] != operation["after_value"]:
                conflicts.add(f"Concurrent changes: {key[0]}/{key[1]}")
    for incoming_op in incoming.values():
        for local_op in local_only.values():
            if local_op["uuid"] not in _ancestors(combined, incoming_op["uuid"]):
                overlap = _groups(incoming_op) & _groups(local_op)
                # Equal final row values can safely converge, while aggregate
                # edits retain conservative conflict handling.
                overlap = {
                    group for group in overlap if group not in {f"{incoming_op['kind']}/{incoming_op['object_key']}"}
                }
                conflicts.update(f"Concurrent aggregate changes: {group}" for group in overlap)
    if not conflicts and incoming:
        rehearsal = sqlite3.connect(":memory:")
        try:
            # A SQL snapshot also supports Python 3.10 and avoids the
            # backup API blocking on our own write transaction.
            rehearsal.executescript("\n".join(destination.iterdump()))
            rehearsal.row_factory = sqlite3.Row
            initialize_connection(rehearsal)
            _apply_state(rehearsal, chosen)
        except (sqlite3.Error, ValueError, RuntimeError) as exc:
            conflicts.add(f"Combined state is invalid: {exc}")
        finally:
            rehearsal.close()
    if conflicts:
        return MergeResult(len(incoming), tuple(sorted(conflicts)))
    if apply and incoming:
        _apply_state(destination, chosen)
        storage = HistoryStorage(destination)
        for operation in incoming.values():
            storage.put_identity(operation["kind"], None, operation["entity_uuid"], active=False)
        for operation in incoming.values():
            storage.append(operation)
        parents = {parent for op in combined.values() for parent in json.loads(op["parents"])}
        storage.set_heads([key for key in combined if key not in parents])
    return MergeResult(len(incoming), (), apply)


def merge_archives(destination: sqlite3.Connection, sources: list[Path], *, apply: bool = True) -> MergeResult:
    """Combine compatible sources in one transaction, rolling everything back on conflict."""
    if destination.in_transaction:
        raise MergeError("Commit or roll back pending edits before merging")
    operations = 0
    destination.execute("BEGIN IMMEDIATE")
    try:
        for source in sources:
            with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as origin:
                origin.row_factory = sqlite3.Row
                origin.execute("BEGIN")
                result = _merge_snapshot(destination, origin, apply=True)
                operations += result.operations
                if result.conflicts:
                    return MergeResult(operations, tuple(f"{source}: {item}" for item in result.conflicts))
        if apply:
            destination.commit()
        return MergeResult(operations, (), apply)
    finally:
        if destination.in_transaction:
            destination.rollback()


def _empty_fork(destination: sqlite3.Connection, source: Path) -> None:
    """Create an empty compatible archive, retaining only campaign metadata and schema."""
    with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as origin:
        origin.row_factory = sqlite3.Row
        origin.execute("BEGIN")
        _check_format(origin)
        _verify_snapshot(origin, _history(origin))
        origin.backup(destination)
    replay = initialize_connection(destination)
    replay(True)
    try:
        for table in reversed(REFERENCES):
            if table in {"text_storage", "visualization_file"} and not _columns(destination, table):
                continue
            destination.execute(f'DELETE FROM "{table}"')
        HistoryStorage(destination).clear()
        for table in ("merge_head", "entity_identity"):
            destination.execute(f'DELETE FROM "{table}"')
        destination.commit()
    finally:
        replay(False)


def merge(sources: list[Path], destination: Path, *, apply: bool = True) -> MergeResult:
    """Merge sources into a filesystem destination, creating a compatible empty fork if needed."""
    if not sources:
        raise MergeError("At least one source archive is required")
    exists = destination.exists()
    uri = destination.resolve().as_uri() + "?mode=rw" if exists else ":memory:"
    with closing(sqlite3.connect(uri, uri=exists)) as target:
        target.row_factory = sqlite3.Row
        initialize_connection(target)
        if not exists:
            _empty_fork(target, sources[0])
        result = merge_archives(target, sources, apply=apply)
        if not exists and result.applied:
            # Exclusive creation prevents overwriting an archive created during planning.
            with destination.open("xb"):
                pass
            try:
                with closing(sqlite3.connect(destination)) as output:
                    target.backup(output)
            except BaseException:
                destination.unlink()
                raise
        return result


def main(args=None, prog=None):
    parser = argparse.ArgumentParser(
        prog=prog,
        description="Merge SOURCE ... into DESTINATION atomically. All archives must share a campaign and baseline.",
    )
    parser.add_argument("sources", nargs="+", metavar="SOURCE", help="Source archives (opened read-only)")
    parser.add_argument("destination", metavar="DESTINATION", help="Destination archive; created if missing")
    parser.add_argument("--dry-run", action="store_true", help="Preview without changing or creating the destination")
    parser.add_argument("-s", "--campaign_store", help="Path to local campaign store", default=None)
    parser.add_argument("-v", "--verbose", action="count", default=0)
    options = set_default_args_from_config(parser.parse_args(args))

    def archive_path(name: str) -> Path:
        path = get_path(name, options.campaign_store)
        return Path(path if path.endswith(".aca") else path + ".aca")

    try:
        result = merge(
            [archive_path(name) for name in options.sources],
            archive_path(options.destination),
            apply=not options.dry_run,
        )
    except (OSError, sqlite3.Error, MergeError) as exc:
        parser.exit(1, f"ERROR: {exc}\n")
    print(result)
    if result.conflicts:
        parser.exit(1)


def ensure_text_storage(con: sqlite3.Connection) -> None:
    """Add replica compression metadata, including capture on existing ACA 0.8 archives."""
    _ensure_optional_table(
        con, "text_storage", "replicaid INT PRIMARY KEY, compression TEXT NOT NULL, lenorig INT NOT NULL"
    )


def ensure_visualization_file(con: sqlite3.Connection) -> None:
    """Add visualization file associations with history capture on existing archives."""
    _ensure_optional_table(
        con, "visualization_file", "visid INT, datasetid INT, role TEXT, PRIMARY KEY (visid, datasetid, role)"
    )


def _ensure_optional_table(con: sqlite3.Connection, table: str, definition: str) -> None:
    if _columns(con, table):
        return
    con.execute(f'CREATE TABLE "{table}" ({definition})')
    if not con.execute("SELECT 1 FROM sqlite_master WHERE name='merge_meta'").fetchone():
        return
    columns = COLUMNS[table].split()
    old = ",".join(f'OLD."{c}"' for c in columns)
    new = ",".join(f'NEW."{c}"' for c in columns)
    nulls = ",".join("NULL" for _ in columns)
    for action, args in {
        "insert": f"NEW.rowid, NEW.rowid, {nulls}, {new}",
        "update": f"NEW.rowid, OLD.rowid, {old}, {new}",
        "delete": f"OLD.rowid, OLD.rowid, {old}, {nulls}",
    }.items():
        con.execute(
            f'CREATE TRIGGER "aca_{table}_{action}" AFTER {action} ON "{table}" '
            f"BEGIN SELECT aca_capture('{table}', '{action}', {args}); END"
        )


if __name__ == "__main__":
    main()
