#!/usr/bin/env python3

# pylint: disable=too-many-lines
# pylint: disable=import-error
# pylint: disable=too-many-arguments
# pylint: disable=too-many-locals
# pylint: disable=unused-argument
# pylint: disable=too-many-positional-arguments

import argparse
import csv
import glob
import json
import re
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import uuid
import zlib
from dataclasses import dataclass
from hashlib import sha1
from io import BytesIO
from os import chdir, getcwd, remove, stat
from os.path import basename, exists, isdir, join, relpath
from pathlib import Path, PurePosixPath
from socket import getfqdn
from time import sleep, time_ns

import adios2  # type: ignore[import-untyped]
import nacl.secret
import nacl.utils
from PIL import Image, UnidentifiedImageError

from .campaign_mode import create_publication_mode
from .config import ACA_VERSION
from .hdf5_metadata import copy_hdf5_file_without_data, is_hdf5_dataset
from .merge import ensure_text_storage
from .prov_store import create_provenance_tables
from .taridx import TARTYPES
from .text_compression import inspect_text_storage, text_dataset_name
from .utils import (
    CURRENT_TIME,
    get_folder_size,
    get_path,
    parse_date_to_utc,
    set_default_args_from_config,
    sql_commit,
    sql_execute,
)

SCALAR_FIELD_FORMAT = "SCALAR_FIELD"
SCALAR_FIELD_KIND = "scalarField"
SCALAR_FIELD_SEQUENCE_COMPATIBILITY_KEYS = (
    "rank",
    "shape",
    "dtype",
    "byte_order",
    "layout",
    "encoding",
    "compression",
    "value_encoding",
)
SUPPORTED_VISUALIZATION_ITEM_FORMATS = {
    "IMAGE": "IMAGE",
    "VIDEO": "VIDEO",
    SCALAR_FIELD_FORMAT: SCALAR_FIELD_FORMAT,
}


def find_host_def(args: argparse.Namespace, hostname: str) -> dict | str | None:
    """
    Return the host's definition dictionary.
    If a hostname in the hosts.yaml is 'XXXX: YYYY' then find the definition for YYYY instead.
    If YYYY is "local" or the user_options.host_name then return the user_options.host_name.
    """
    hostopt = args.host_options.get(hostname)
    if hostopt is not None:
        if isinstance(hostopt, dict):
            return hostopt
        if isinstance(hostopt, str):
            if hostopt.lower() == "local":
                return args.user_options.host_name
            return find_host_def(args, hostopt)
    return None


def set_default_args(args: argparse.Namespace) -> argparse.Namespace:
    """Set default values after user arguments are already parsed"""
    set_default_args_from_config(args, True)

    args.remote_data = False
    args.s3_endpoint = None
    if not args.hostname:
        args.hostname = args.user_options.host_name
    elif args.hostname in args.host_options and args.hostname != args.user_options.host_name:
        hostopt = find_host_def(args, args.hostname)
        if hostopt is not None and isinstance(hostopt, dict):
            args.remote_data = True
            opt_id = next(iter(hostopt))
            print(f"opt_id = {opt_id}  type = {type(opt_id)}")
            if hostopt[opt_id]["protocol"].casefold() == "s3":
                args.s3_endpoint = hostopt[opt_id]["endpoint"]
                if args.s3_bucket is None:
                    print("ERROR: Remote option for an S3 server requires --s3_bucket")
                    sys.exit(1)
                if args.s3_datetime is None:
                    print("ERROR: Remote option for an S3 server requires --s3_datetime")
                    sys.exit(1)

    args.campaign_file_name = get_path(args.archive, args.campaign_store)
    if not args.campaign_file_name.endswith(".aca"):
        args.campaign_file_name += ".aca"

    args.local_campaign_dir = ".adios-campaign/"

    if args.verbose > 0:
        print(f"# Verbosity = {args.verbose}")
        print(f"# Campaign File Name = {args.campaign_file_name}")
        print(f"# Campaign Store = {args.campaign_store}")
        print(f"# Host name = {args.hostname}")
        print(f"# Key file = {args.keyfile}")

    return args


def is_adios_dataset(dataset):
    if not isdir(dataset):
        return False
    if not exists(dataset + "/" + "md.idx"):
        return False
    if not exists(dataset + "/" + "data.0"):
        return False
    return True


def compress_bytes(b: bytes) -> tuple[bytes, int, int, str]:
    comp_obj = zlib.compressobj()
    compressed = bytearray()
    len_orig = len(b)
    len_compressed = 0
    checksum = sha1(b)

    c_block = comp_obj.compress(b)
    compressed += c_block
    len_compressed += len(c_block)

    c_block = comp_obj.flush()
    compressed += c_block
    len_compressed += len(c_block)

    return bytes(memoryview(compressed)), len_orig, len_compressed, checksum.hexdigest()


def compress_file(f) -> tuple[bytes, int, int, str]:
    comp_obj = zlib.compressobj()
    compressed = bytearray()
    blocksize = 1073741824  # 1GB #1024*1048576
    len_orig = 0
    len_compressed = 0
    checksum = sha1()
    block = f.read(blocksize)
    while block:
        len_orig += len(block)
        c_block = comp_obj.compress(block)
        compressed += c_block
        len_compressed += len(c_block)
        checksum.update(block)
        block = f.read(blocksize)
    c_block = comp_obj.flush()
    compressed += c_block
    len_compressed += len(c_block)

    return bytes(memoryview(compressed)), len_orig, len_compressed, checksum.hexdigest()


def decompress_buffer(buf: bytearray):
    data = zlib.decompress(buf)
    return data


def encrypt_buffer(args: argparse.Namespace, buf: bytes):
    if args.encryption_key:
        box = nacl.secret.SecretBox(args.encryption_key)
        nonce = nacl.utils.random(nacl.secret.SecretBox.NONCE_SIZE)
        e = box.encrypt(buf, nonce)
        if is_verbose(args):
            print("Encoded buffer size: ", len(e))
        return e
    return buf


def is_verbose(args: argparse.Namespace) -> bool:
    return int(getattr(args, "verbose", 0) or 0) > 0


def lastrowid_or_zero(cur_ds: sqlite3.Cursor) -> int:
    row_id = cur_ds.lastrowid
    if not row_id:
        row_id = 0
    return row_id


def add_file_to_archive(
    args: argparse.Namespace,
    filename: str,
    cur: sqlite3.Cursor,
    rep_id: int,
    mt: float = 0.0,
    filename_as_recorded: str = "",
    compress: bool = True,
    content: bytes | None = None,
    indent: str = "",
):
    if compress:
        compressed = 1
        if content is not None:
            compressed_data, len_orig, len_compressed, checksum = compress_bytes(content)
        else:
            try:
                with open(filename, "rb") as f:
                    compressed_data, len_orig, len_compressed, checksum = compress_file(f)

            except IOError:
                print(f"{indent}ERROR While reading file {filename}")
                return
    else:
        compressed = 0
        if content is not None:
            compressed_data = content
        else:
            try:
                with open(filename, "rb") as f:
                    compressed_data = f.read()
            except IOError:
                print(f"{indent}ERROR While reading file {filename}")
                return
        len_orig = len(compressed_data)
        len_compressed = len_orig
        checksum = sha1(compressed_data).hexdigest()

    encrypted_data = encrypt_buffer(args, compressed_data)

    if mt == 0.0 and content is None:
        statres = stat(filename)
        mt = statres.st_mtime_ns

    if len(filename_as_recorded) == 0:
        filename_as_recorded = filename

    cur_file = sql_execute(
        cur,
        "select file.fileid from file "
        "join repfiles on file.fileid = repfiles.fileid "
        "where repfiles.replicaid = ? and file.name = ?",
        (rep_id, filename_as_recorded),
    )
    row = cur_file.fetchone()
    if row is None:
        cur_file = sql_execute(
            cur,
            "insert into file "
            "(name, compression, lenorig, lencompressed, modtime, checksum, data) "
            "values (?, ?, ?, ?, ?, ?, ?) "
            "returning fileid",
            (
                filename_as_recorded,
                compressed,
                len_orig,
                len_compressed,
                mt,
                checksum,
                encrypted_data,
            ),
        )
        fileid = cur_file.fetchone()[0]
        sql_execute(
            cur,
            "insert into repfiles (replicaid, fileid) values (?, ?)",
            (rep_id, fileid),
        )
    else:
        fileid = row[0]
        sql_execute(
            cur,
            "update file set compression = ?, lenorig = ?, lencompressed = ?, modtime = ?, checksum = ?, data = ? "
            "where fileid = ?",
            (
                compressed,
                len_orig,
                len_compressed,
                mt,
                checksum,
                encrypted_data,
                fileid,
            ),
        )


def add_replica_to_archive(
    host_id: int,
    dir_id: int,
    archive_id: int,
    key_id: int,
    dataset: str,
    cur: sqlite3.Cursor,
    datasetid: int,
    mt: float,
    size: int,
    indent: str = "",
    verbose: bool = True,
) -> int:
    if verbose:
        print(f"{indent}Add replica {dataset} to archive")
        print(
            f"{indent}add_replica_to_archive(host={host_id}, dir={dir_id}, archive={archive_id}, "
            f"key={key_id}, name={dataset} dsid={datasetid}, time={mt}, size={size})"
        )
    cur_ds = sql_execute(
        cur,
        "insert into replica (datasetid, hostid, dirid, archiveid, name, modtime, deltime, keyid, size) "
        "values  (?, ?, ?, ?, ?, ?, ?, ?, ?) "
        "on conflict (datasetid, hostid, dirid, archiveid, name) "
        "do update set modtime = excluded.modtime, deltime = excluded.deltime, "
        "keyid = excluded.keyid, size = excluded.size "
        "returning rowid",
        (datasetid, host_id, dir_id, archive_id, dataset, mt, 0, key_id, size),
    )
    row_id = cur_ds.fetchone()[0]
    if verbose:
        print(f"{indent}  Replica rowid = {row_id}")
    return row_id


def add_dataset_to_archive(
    name: str,
    cur: sqlite3.Cursor,
    unique_id: str,
    fileformat: str,
    mt: float = 0.0,
    indent: str = "",
    verbose: bool = True,
) -> int:
    if verbose:
        print(f"{indent}Add dataset {name} to archive")
    cur_ds = sql_execute(
        cur,
        "insert into dataset (name, uuid, modtime, deltime, fileformat, tsid, tsorder) "
        "values  (?, ?, ?, ?, ?, ?, ?) "
        "on conflict (name) do update set deltime = excluded.deltime "
        "returning rowid",
        (name, unique_id, mt, 0, fileformat, 0, 0),
    )
    dataset_id = cur_ds.fetchone()[0]
    return dataset_id


def add_resolution_to_archive(
    rep_id: int,
    x: int,
    y: int,
    cur: sqlite3.Cursor,
    indent: str = "",
    verbose: bool = True,
) -> int:
    if verbose:
        print(f"{indent}Add resolution {x} {y} for replica {rep_id} to archive")
    cur_ds = sql_execute(
        cur,
        "insert into resolution (replicaid, x, y) "
        "values  (?, ?, ?) "
        "on conflict (replicaid) do update set x = excluded.x, y = excluded.y returning rowid",
        (rep_id, x, y),
    )
    row_id = cur_ds.fetchone()[0]
    return row_id


def ensure_scalar_field_tables(cur: sqlite3.Cursor, con: sqlite3.Connection):
    sql_execute(
        cur,
        "create table if not exists scalar_field" + "(datasetid INT PRIMARY KEY, metadata TEXT)",
    )
    sql_commit(con)


def add_scalar_field_metadata_to_archive(
    datasetid: int,
    metadata: dict,
    cur: sqlite3.Cursor,
    indent: str = "",
    verbose: bool = True,
) -> int:
    if verbose:
        print(f"{indent}Add scalar field metadata for dataset {datasetid} to archive")
    cur_ds = sql_execute(
        cur,
        "insert into scalar_field (datasetid, metadata) values (?, ?) "
        "on conflict (datasetid) do update set metadata = excluded.metadata returning rowid",
        (datasetid, json.dumps(metadata, sort_keys=True)),
    )
    row_id = cur_ds.fetchone()[0]
    return row_id


def _scalar_field_metadata_for_dataset(cur: sqlite3.Cursor, datasetid: int, dataset_name: str) -> dict:
    res = sql_execute(cur, "select metadata from scalar_field where datasetid = ?", (datasetid,))
    row = res.fetchone()
    if row is None or not row[0]:
        raise ValueError(f"SCALAR_FIELD dataset is missing scalar metadata: {dataset_name}")
    try:
        metadata = json.loads(row[0])
    except Exception as exc:
        raise ValueError(f"SCALAR_FIELD dataset has invalid scalar metadata: {dataset_name}") from exc
    if not isinstance(metadata, dict):
        raise ValueError(f"SCALAR_FIELD dataset metadata must be a JSON object: {dataset_name}")
    return metadata


def _scalar_field_sequence_signature(metadata: dict, dataset_name: str) -> tuple:
    try:
        shape = metadata.get("shape", [])
        if not isinstance(shape, list) or len(shape) != 2:
            raise ValueError
        rank = int(metadata.get("rank", len(shape)))
        shape_tuple = (int(shape[0]), int(shape[1]))
        dtype = str(metadata.get("dtype", "") or "").strip()
        byte_order = str(metadata.get("byte_order", "") or "").strip().lower()
        layout = str(metadata.get("layout", "") or "").strip().lower()
        encoding = str(metadata.get("encoding", "") or "").strip().lower()
        compression = str(metadata.get("compression", "") or "").strip().lower()
        value_encoding = str(metadata.get("value_encoding", "") or "").strip().lower()
    except Exception as exc:
        raise ValueError(f"SCALAR_FIELD dataset has invalid shape/rank metadata: {dataset_name}") from exc

    normalized = {
        "rank": rank,
        "shape": shape_tuple,
        "dtype": dtype,
        "byte_order": byte_order,
        "layout": layout,
        "encoding": encoding,
        "compression": compression,
        "value_encoding": value_encoding,
    }
    missing = [key for key, value in normalized.items() if value in {"", ()}]
    if missing:
        raise ValueError(f"SCALAR_FIELD dataset metadata is missing {', '.join(missing)}: {dataset_name}")
    if rank != 2:
        raise ValueError(f"SCALAR_FIELD visualization items must be rank 2: {dataset_name}")
    if shape_tuple[0] <= 0 or shape_tuple[1] <= 0:
        raise ValueError(f"SCALAR_FIELD visualization item shape dimensions must be positive: {dataset_name}")

    return tuple(normalized[key] for key in SCALAR_FIELD_SEQUENCE_COMPATIBILITY_KEYS)


def ensure_visualization_tables(cur: sqlite3.Cursor, con: sqlite3.Connection, commit: bool = True):
    sql_execute(
        cur,
        "create table if not exists visualization_sequence"
        + "(visid INTEGER PRIMARY KEY, name TEXT UNIQUE, vistype TEXT, thumbnail_itemuuid TEXT, metadata TEXT)",
    )
    sql_execute(
        cur,
        "create table if not exists visualization_variable"
        + " (visid INT, datasetid INT, variable_name TEXT, role TEXT, "
        + "PRIMARY KEY (visid, datasetid, variable_name, role))",
    )
    sql_execute(
        cur,
        "create table if not exists visualization_file"
        + " (visid INT, datasetid INT, role TEXT, "
        + "PRIMARY KEY (visid, datasetid, role))",
    )
    sql_execute(
        cur,
        "create table if not exists visualization_item"
        + " (visid INT, item_order INT, item_type TEXT, item_uuid TEXT, metadata TEXT, "
        + "PRIMARY KEY (visid, item_order))",
    )
    from .merge import ensure_visualization_file  # pylint: disable=import-outside-toplevel

    ensure_visualization_file(con)
    if commit:
        sql_commit(con)


def _serialize_visualization_metadata(metadata) -> str | None:
    if metadata is None:
        return None
    if isinstance(metadata, str):
        metadata_str = metadata.strip()
        return metadata_str or None
    return json.dumps(metadata, sort_keys=True)


def _resolve_live_dataset(cur: sqlite3.Cursor, dataset_name: str) -> tuple[int, str, str]:
    res = sql_execute(
        cur,
        "select rowid, uuid, fileformat from dataset where name = ? and deltime = 0",
        (dataset_name,),
    )
    row = res.fetchone()
    if row is None:
        raise LookupError(f"Dataset not found or deleted: {dataset_name}")
    return int(row[0]), str(row[1]), str(row[2])


def _resolve_live_dataset_by_uuid(cur: sqlite3.Cursor, dataset_uuid: str) -> tuple[int, str, str]:
    res = sql_execute(
        cur,
        "select rowid, name, fileformat from dataset where uuid = ? and deltime = 0 order by rowid limit 1",
        (dataset_uuid,),
    )
    row = res.fetchone()
    if row is None:
        raise LookupError(f"Dataset UUID not found or deleted: {dataset_uuid}")
    return int(row[0]), str(row[1]), str(row[2])


def _normalize_visualization_variable_specs(variables, default_source_dataset: str = "") -> list[dict[str, str]]:
    if variables is None:
        return []

    normalized: list[dict[str, str]] = []
    for entry in variables:
        variable_name = ""
        role = "primary"
        source_dataset_name = default_source_dataset

        if isinstance(entry, str):
            variable_name = entry.strip()
        elif isinstance(entry, dict):
            variable_name = str(entry.get("name", "") or "").strip()
            role = str(entry.get("role", entry.get("use", "primary")) or "primary").strip()
            source_dataset_name = str(
                entry.get("source_dataset", default_source_dataset) or default_source_dataset
            ).strip()
        elif isinstance(entry, (list, tuple)):
            if len(entry) == 0:
                continue
            variable_name = str(entry[0]).strip()
            if len(entry) >= 2:
                role = str(entry[1] or "primary").strip()
            if len(entry) >= 3:
                source_dataset_name = str(entry[2] or default_source_dataset).strip()
        else:
            raise ValueError(f"Unsupported visualization variable spec: {entry!r}")

        if not variable_name:
            raise ValueError(f"Invalid visualization variable spec without a name: {entry!r}")
        if not role:
            role = "primary"
        if not source_dataset_name:
            raise ValueError(
                f"Visualization variable '{variable_name}' must specify source_dataset or use source_dataset=..."
            )
        normalized.append(
            {
                "name": variable_name,
                "role": role,
                "source_dataset": source_dataset_name,
            }
        )

    return normalized


def _normalize_visualization_file_specs(files) -> list[dict[str, str]]:
    if files is None:
        return []
    if isinstance(files, (str, Path)):
        files = [files]
    normalized = []
    for entry in files:
        if isinstance(entry, (str, Path)):
            dataset_name, role = str(entry), "source"
        elif isinstance(entry, dict):
            dataset_name = str(entry.get("dataset", entry.get("name", "")) or "").strip()
            role = str(entry.get("role", "source") or "source").strip()
        else:
            raise ValueError(f"Unsupported visualization file specification: {entry!r}")
        if not dataset_name:
            raise ValueError("Visualization file specifications require a dataset name")
        if not role:
            raise ValueError("Visualization file roles must be non-empty")
        spec = {"dataset": dataset_name, "role": role}
        if spec not in normalized:
            normalized.append(spec)
    return normalized


def _normalize_visualization_items(items) -> list[dict[str, str | None]]:
    if not items:
        raise ValueError("visualization_sequence requires at least one item")

    normalized: list[dict[str, str | None]] = []
    for item in items:
        item_type = "IMAGE"
        item_uuid = ""
        item_name = ""
        item_metadata = None

        if isinstance(item, str):
            item_name = item.strip()
        elif isinstance(item, dict):
            item_type = str(item.get("type", "IMAGE") or "IMAGE").strip().upper()
            item_uuid = str(item.get("uuid", "") or "").strip()
            item_name = str(item.get("name", "") or "").strip()
            item_metadata = _serialize_visualization_metadata(item.get("metadata"))
        else:
            raise ValueError(f"Unsupported visualization item spec: {item!r}")

        if item_type not in SUPPORTED_VISUALIZATION_ITEM_FORMATS:
            supported = ", ".join(sorted(SUPPORTED_VISUALIZATION_ITEM_FORMATS))
            raise ValueError(f"Unsupported visualization item type: {item_type}. Supported types: {supported}")
        if not item_uuid and not item_name:
            raise ValueError(f"Visualization item requires either name or uuid: {item!r}")
        normalized.append(
            {
                "type": item_type,
                "uuid": item_uuid or None,
                "name": item_name or None,
                "metadata": item_metadata,
            }
        )

    return normalized


def add_visualization_sequence(  # pylint: disable=too-many-statements
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    con: sqlite3.Connection,
    commit: bool = True,
) -> int:
    ensure_visualization_tables(cur, con, commit=commit)

    sequence_name = str(args.name or "").strip()
    if not sequence_name:
        raise ValueError("visualization_sequence requires a non-empty name")

    vis_type = str(args.vis_type or "").strip()
    if not vis_type:
        raise ValueError("visualization_sequence requires a non-empty vis_type")

    default_source_dataset = str(getattr(args, "source_dataset", "") or "").strip()
    variable_specs = _normalize_visualization_variable_specs(args.variables, default_source_dataset)
    file_specs = _normalize_visualization_file_specs(getattr(args, "source_files", None))
    item_specs = _normalize_visualization_items(args.items)
    item_types = {str(item_spec["type"]) for item_spec in item_specs}
    if len(item_types) > 1:
        raise ValueError("Visualization sequence items must all have the same type; mixed item types are not supported")

    source_dataset_ids: dict[str, int] = {}
    for variable_spec in variable_specs:
        dataset_name = variable_spec["source_dataset"]
        if dataset_name not in source_dataset_ids:
            dataset_id, _dataset_uuid, _fileformat = _resolve_live_dataset(cur, dataset_name)
            source_dataset_ids[dataset_name] = dataset_id
    file_dataset_ids: dict[str, int] = {}
    for file_spec in file_specs:
        dataset_name = file_spec["dataset"]
        if dataset_name not in file_dataset_ids:
            dataset_id, _dataset_uuid, _fileformat = _resolve_live_dataset(cur, dataset_name)
            file_dataset_ids[dataset_name] = dataset_id

    thumbnail_itemuuid = None
    thumbnail_name = str(getattr(args, "thumbnail_name", "") or "").strip()
    thumbnail_uuid = str(getattr(args, "thumbnail_uuid", "") or "").strip()
    if thumbnail_uuid:
        _thumb_id, _thumb_name, thumb_fileformat = _resolve_live_dataset_by_uuid(cur, thumbnail_uuid)
        if thumb_fileformat != "IMAGE":
            raise ValueError(f"thumbnail_uuid must refer to an IMAGE dataset, not {thumb_fileformat}")
        thumbnail_itemuuid = thumbnail_uuid
    elif thumbnail_name:
        _thumb_id, thumbnail_itemuuid, thumb_fileformat = _resolve_live_dataset(cur, thumbnail_name)
        if thumb_fileformat != "IMAGE":
            raise ValueError(f"thumbnail_name must refer to an IMAGE dataset, not {thumb_fileformat}")

    resolved_items: list[dict[str, str | None]] = []
    scalar_field_signature = None
    scalar_field_signature_name = ""
    for item_spec in item_specs:
        item_uuid = item_spec["uuid"]
        item_name = item_spec["name"]
        if item_uuid:
            item_id, resolved_name, item_fileformat = _resolve_live_dataset_by_uuid(cur, str(item_uuid))
        else:
            item_id, item_uuid, item_fileformat = _resolve_live_dataset(cur, str(item_name))
            resolved_name = str(item_name)
        expected_format = SUPPORTED_VISUALIZATION_ITEM_FORMATS[str(item_spec["type"])]
        if item_fileformat != expected_format:
            raise ValueError(
                f"Visualization item type {item_spec['type']} must refer to a {expected_format} dataset, "
                f"not {item_fileformat}"
            )
        if expected_format == SCALAR_FIELD_FORMAT:
            scalar_metadata = _scalar_field_metadata_for_dataset(cur, item_id, resolved_name)
            signature = _scalar_field_sequence_signature(scalar_metadata, resolved_name)
            if scalar_field_signature is None:
                scalar_field_signature = signature
                scalar_field_signature_name = resolved_name
            elif signature != scalar_field_signature:
                raise ValueError(
                    "All SCALAR_FIELD items in a visualization sequence must have compatible metadata "
                    f"(rank, shape, dtype, byte order, layout, encoding, compression, value encoding). "
                    f"First item: {scalar_field_signature_name}; mismatched item: {resolved_name}"
                )
        resolved_items.append(
            {
                "type": str(item_spec["type"]),
                "uuid": str(item_uuid),
                "metadata": item_spec["metadata"],
            }
        )

    metadata_text = _serialize_visualization_metadata(args.metadata)

    res = sql_execute(cur, "select visid from visualization_sequence where name = ?", (sequence_name,))
    row = res.fetchone()
    visid = None
    if row is not None:
        visid = int(row[0])
        if not args.replace:
            raise ValueError(f"Visualization sequence already exists: {sequence_name}")
        sql_execute(
            cur,
            "update visualization_sequence set vistype = ?, thumbnail_itemuuid = ?, metadata = ? where visid = ?",
            (vis_type, thumbnail_itemuuid, metadata_text, visid),
        )
        sql_execute(cur, "delete from visualization_variable where visid = ?", (visid,))
        sql_execute(cur, "delete from visualization_file where visid = ?", (visid,))
        sql_execute(cur, "delete from visualization_item where visid = ?", (visid,))
    else:
        cur_vis = sql_execute(
            cur,
            "insert into visualization_sequence (name, vistype, thumbnail_itemuuid, metadata) "
            "values (?, ?, ?, ?) returning visid",
            (sequence_name, vis_type, thumbnail_itemuuid, metadata_text),
        )
        visid = int(cur_vis.fetchone()[0])

    for variable_spec in variable_specs:
        source_dataset_name = variable_spec["source_dataset"]
        sql_execute(
            cur,
            "insert into visualization_variable (visid, datasetid, variable_name, role) values (?, ?, ?, ?)",
            (
                visid,
                source_dataset_ids[source_dataset_name],
                variable_spec["name"],
                variable_spec["role"],
            ),
        )

    for file_spec in file_specs:
        sql_execute(
            cur,
            "insert into visualization_file (visid, datasetid, role) values (?, ?, ?)",
            (visid, file_dataset_ids[file_spec["dataset"]], file_spec["role"]),
        )

    for item_order, item_spec in enumerate(resolved_items):
        sql_execute(
            cur,
            "insert into visualization_item (visid, item_order, item_type, item_uuid, metadata) values (?, ?, ?, ?, ?)",
            (
                visid,
                item_order,
                item_spec["type"],
                item_spec["uuid"],
                item_spec["metadata"],
            ),
        )

    if commit:
        sql_commit(con)
    return visid


@dataclass(frozen=True)
class RecordedLocation:
    """Final dataset identity and replica location, independent of reader input paths."""

    dataset_uuid: str
    archive_id: int
    name: str


def process_data(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    host_id: int,
    dir_id: int,
    key_id: int,
    dirpath: str,
    location: str,
    *,
    recorded_location: RecordedLocation | None = None,
):
    for entry in args.files:
        dataset_name = entry
        if args.name is not None:
            dataset_name = args.name
        recorded = recorded_location or RecordedLocation(
            uuid.uuid3(uuid.NAMESPACE_URL, location + "/" + entry).hex, 0, entry
        )
        unique_id = recorded.dataset_uuid
        ds_id = 0

        if args.remote_data:
            filesize = 0
            if getattr(args, "s3_datetime", None):
                mt = parse_date_to_utc(args.s3_datetime)
            else:
                mt = 0
        else:
            statres = stat(entry)
            mt = statres.st_mtime_ns
            filesize = statres.st_size

        if args.remote_data:
            ds_id = add_dataset_to_archive(dataset_name, cur, unique_id, "ADIOS", mt)
            rep_id = add_replica_to_archive(
                host_id,
                dir_id,
                recorded.archive_id,
                key_id,
                recorded.name,
                cur,
                ds_id,
                mt,
                filesize,
                indent="  ",
            )
        elif is_adios_dataset(entry):
            ds_id = add_dataset_to_archive(dataset_name, cur, unique_id, "ADIOS", mt)
            filesize = get_folder_size(entry)
            rep_id = add_replica_to_archive(
                host_id,
                dir_id,
                recorded.archive_id,
                key_id,
                recorded.name,
                cur,
                ds_id,
                mt,
                filesize,
                indent="  ",
            )
            include_md_files = False
            try:
                with adios2.FileReader(entry) as fr:
                    md = fr.get_metadata()
                    add_file_to_archive(
                        args, "", cur, rep_id, mt=mt, filename_as_recorded="metadata", compress=True, content=md
                    )
            except ValueError:
                include_md_files = True
            cwd = getcwd()
            chdir(entry)
            files: list[str] = []
            if include_md_files:
                files = glob.glob("*md.*")
            profile_list = glob.glob("profiling.json")
            files += profile_list
            for f in files:
                add_file_to_archive(args, f, cur, rep_id)
            chdir(cwd)
        elif is_hdf5_dataset(entry):
            mdfilename = "/tmp/md_" + basename(entry)
            copy_hdf5_file_without_data(entry, mdfilename)
            ds_id = add_dataset_to_archive(dataset_name, cur, unique_id, "HDF5", mt)
            rep_id = add_replica_to_archive(
                host_id,
                dir_id,
                recorded.archive_id,
                key_id,
                recorded.name,
                cur,
                ds_id,
                mt,
                filesize,
                indent="  ",
            )
            add_file_to_archive(args, mdfilename, cur, rep_id, mt, basename(entry))
            remove(mdfilename)
        else:
            print(f"WARNING: Data {entry} is neither an ADIOS nor an HDF5 file. Skip")


def process_text_files(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    host_id: int,
    dir_id: int,
    key_id: int,
    dirpath: str,
    location: str,
    *,
    recorded_location: RecordedLocation | None = None,
):
    for entry in args.files:
        print(f"Process entry {entry}:")
        dataset = entry
        if args.name is not None:
            dataset = args.name
        statres = stat(entry)
        ct = statres.st_mtime_ns
        filesize = statres.st_size
        replica_name = relpath(entry, location) if Path(entry).is_absolute() else entry
        recorded = recorded_location or RecordedLocation(
            uuid.uuid3(uuid.NAMESPACE_URL, location + "/" + entry).hex, 0, replica_name
        )
        compression, length = inspect_text_storage(entry)
        if args.name is None and compression != "none":
            dataset = text_dataset_name(dataset)
        ds_id = add_dataset_to_archive(dataset, cur, recorded.dataset_uuid, "TEXT", ct)
        rep_id = add_replica_to_archive(
            host_id, dir_id, recorded.archive_id, key_id, recorded.name, cur, ds_id, ct, filesize, indent="  "
        )
        ensure_text_storage(cur.connection)
        cur.execute(
            "INSERT INTO text_storage VALUES (?, ?, ?) ON CONFLICT(replicaid) DO UPDATE "
            "SET compression=excluded.compression, lenorig=excluded.lenorig",
            (rep_id, compression, length),
        )
        if args.store:
            filename_as_recorded = str(getattr(args, "filename_as_recorded", "") or basename(entry))
            add_file_to_archive(args, entry, cur, rep_id, ct, filename_as_recorded, compress=compression == "none")


def process_image(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    host_id: int,
    dir_id: int,
    key_id: int,
    dirpath: str,
    location: str,
    *,
    recorded_location: RecordedLocation | None = None,
):
    dataset = args.file
    if args.name is not None:
        dataset = args.name
    verbose = is_verbose(args)

    statres = stat(args.file)
    mt = statres.st_mtime_ns
    filesize = statres.st_size
    recorded = recorded_location or RecordedLocation(
        uuid.uuid3(uuid.NAMESPACE_URL, location + "/" + args.file).hex, 0, args.file
    )
    if verbose:
        print(f"Process image {location}/{args.file}")

    img = Image.open(args.file)
    imgres = img.size

    ds_id = add_dataset_to_archive(dataset, cur, recorded.dataset_uuid, "IMAGE", mt, indent="  ", verbose=verbose)
    rep_id = add_replica_to_archive(
        host_id,
        dir_id,
        recorded.archive_id,
        key_id,
        recorded.name,
        cur,
        ds_id,
        mt,
        filesize,
        indent="  ",
        verbose=verbose,
    )
    add_resolution_to_archive(rep_id, imgres[0], imgres[1], cur, indent="  ", verbose=verbose)

    if args.store or args.thumbnail is not None:
        imgsuffix = Path(args.file).suffix
        if args.store:
            if verbose:
                print("Storing the image in the archive")
            resname = f"{imgres[0]}x{imgres[1]}{imgsuffix}"
            add_file_to_archive(args, args.file, cur, rep_id, mt, resname, compress=False, indent="  ")

        else:
            if verbose:
                print(f"  Make thumbnail image with resolution {args.thumbnail}")
            img.thumbnail(args.thumbnail)
            imgres = img.size
            resname = f"{imgres[0]}x{imgres[1]}{imgsuffix}"
            now = time_ns()
            thumbfilename = "/tmp/" + basename(resname)
            img.save(thumbfilename)
            statres = stat(thumbfilename)
            mt = statres.st_mtime_ns
            filesize = statres.st_size
            thumb_rep_id = add_replica_to_archive(
                host_id,
                dir_id,
                0,
                key_id,
                join("thumbnails", args.file.lstrip("/")),
                cur,
                ds_id,
                now,
                filesize,
                indent="  ",
                verbose=verbose,
            )
            add_file_to_archive(
                args,
                thumbfilename,
                cur,
                thumb_rep_id,
                now,
                resname,
                compress=False,
                indent="  ",
            )
            add_resolution_to_archive(thumb_rep_id, imgres[0], imgres[1], cur, indent="  ", verbose=verbose)
            remove(thumbfilename)


def probe_video_frame_count(file_path: str | Path) -> int | None:
    """Return the first video stream's frame count when ffprobe is available."""
    ffprobe = shutil.which("ffprobe")
    if ffprobe is None:
        return None

    base_command = [
        ffprobe,
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=nb_frames,nb_read_frames",
        "-of",
        "json",
        str(file_path),
    ]
    for command in (base_command, base_command[:1] + ["-count_frames"] + base_command[1:]):
        result = subprocess.run(command, check=False, capture_output=True, text=True)
        if result.returncode != 0:
            continue
        try:
            streams = json.loads(result.stdout).get("streams", [])
            if not streams:
                return None
            stream = streams[0]
            count = stream.get("nb_read_frames") or stream.get("nb_frames")
            frame_count = int(count)
            if frame_count > 0:
                return frame_count
        except (ValueError, TypeError, json.JSONDecodeError):
            continue
    return None


def process_video(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    host_id: int,
    dir_id: int,
    key_id: int,
    dirpath: str,
    location: str,
):
    """Register an opaque video file and optionally embed its bytes."""
    file_path = str(args.file)
    dataset_name = str(args.name or file_path)
    statres = stat(file_path)
    mod_time = statres.st_mtime_ns
    file_size = statres.st_size
    unique_id = uuid.uuid3(uuid.NAMESPACE_URL, location + "/" + file_path).hex
    dataset_id = add_dataset_to_archive(dataset_name, cur, unique_id, "VIDEO", mod_time)
    replica_id = add_replica_to_archive(
        host_id,
        dir_id,
        0,
        key_id,
        file_path,
        cur,
        dataset_id,
        mod_time,
        file_size,
        indent="  ",
    )
    if args.store:
        add_file_to_archive(args, file_path, cur, replica_id, mod_time, basename(file_path), compress=False)


def process_image_data(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    host_id: int,
    dir_id: int,
    key_id: int,
    dirpath: str,
    location: str,
):
    image_bytes = bytes(args.image_data)
    image_format = str(args.image_format or "").strip()
    if not image_format:
        raise ValueError("image_data requires image_format")
    if not getattr(args, "store", True):
        raise ValueError("image_data requires store=True because in-memory images have no external replica path")

    suffix = "." + image_format.lower().lstrip(".")
    if args.name is not None:
        dataset = args.name
        unique_id = uuid.uuid3(uuid.NAMESPACE_URL, location + "/" + dataset).hex
    else:
        checksum = sha1(image_bytes).hexdigest()
        unique_id = uuid.uuid5(uuid.NAMESPACE_OID, checksum).hex
        dataset = f"memory-images/image-{unique_id[:12]}{suffix}"

    replica_name = getattr(args, "replica_name", "") or join("memory-images", f"{unique_id}{suffix}")

    mt = time_ns()
    filesize = len(image_bytes)
    verbose = is_verbose(args)
    if verbose:
        print(f"Process in-memory image {dataset}")

    img = Image.open(BytesIO(image_bytes))
    img.load()
    imgres = img.size

    ds_id = add_dataset_to_archive(dataset, cur, unique_id, "IMAGE", mt, indent="  ", verbose=verbose)
    rep_id = add_replica_to_archive(
        host_id,
        dir_id,
        0,
        key_id,
        replica_name,
        cur,
        ds_id,
        mt,
        filesize,
        indent="  ",
        verbose=verbose,
    )
    add_resolution_to_archive(rep_id, imgres[0], imgres[1], cur, indent="  ", verbose=verbose)

    resname = f"{imgres[0]}x{imgres[1]}{suffix}"
    add_file_to_archive(args, "", cur, rep_id, mt, resname, compress=False, content=image_bytes, indent="  ")

    if args.thumbnail is not None:
        if verbose:
            print(f"  Make thumbnail image with resolution {args.thumbnail}")
        thumb_img = img.copy()
        thumb_img.thumbnail(args.thumbnail)
        thumb_res = thumb_img.size
        thumb_buffer = BytesIO()
        thumb_img.save(thumb_buffer, format=image_format.upper())
        thumb_bytes = thumb_buffer.getvalue()
        thumb_now = time_ns()
        thumb_rep_id = add_replica_to_archive(
            host_id,
            dir_id,
            0,
            key_id,
            join("thumbnails", replica_name),
            cur,
            ds_id,
            thumb_now,
            len(thumb_bytes),
            indent="  ",
            verbose=verbose,
        )
        thumb_resname = f"{thumb_res[0]}x{thumb_res[1]}{suffix}"
        add_file_to_archive(
            args,
            "",
            cur,
            thumb_rep_id,
            thumb_now,
            thumb_resname,
            compress=False,
            content=thumb_bytes,
            indent="  ",
        )
        add_resolution_to_archive(thumb_rep_id, thumb_res[0], thumb_res[1], cur, indent="  ", verbose=verbose)


def process_scalar_field_data(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    host_id: int,
    dir_id: int,
    key_id: int,
    dirpath: str,
    location: str,
):
    payload = bytes(args.scalar_field_data)
    metadata = dict(getattr(args, "scalar_field_metadata", {}) or {})
    if not payload:
        raise ValueError("scalar_field_data requires a non-empty payload")

    if metadata.get("kind") != SCALAR_FIELD_KIND:
        raise ValueError(f"scalar_field_data metadata.kind must be {SCALAR_FIELD_KIND!r}")
    if str(metadata.get("encoding", "") or "").lower() != "raw":
        raise ValueError("Only raw scalar field encoding is supported currently")
    if str(metadata.get("compression", "") or "").lower() != "none":
        raise ValueError("Only uncompressed scalar field payloads are supported currently")

    shape = metadata.get("shape", [])
    if not isinstance(shape, list) or len(shape) != 2:
        raise ValueError("scalar_field_data metadata.shape must be [height, width]")
    height = int(shape[0])
    width = int(shape[1])
    if height <= 0 or width <= 0:
        raise ValueError("scalar_field_data shape dimensions must be positive")

    dtype = str(metadata.get("dtype", "") or "").strip()
    if not dtype:
        raise ValueError("scalar_field_data metadata.dtype is required")

    if args.name is not None:
        dataset = args.name
        unique_id = uuid.uuid3(uuid.NAMESPACE_URL, location + "/" + dataset).hex
    else:
        checksum = sha1(payload + json.dumps(metadata, sort_keys=True).encode("utf-8")).hexdigest()
        unique_id = uuid.uuid5(uuid.NAMESPACE_OID, checksum).hex
        dataset = f"memory-scalar-fields/scalar-{unique_id[:12]}.raw"

    replica_name = getattr(args, "replica_name", "") or join("memory-scalar-fields", f"{unique_id}.raw")

    mt = time_ns()
    verbose = is_verbose(args)
    if verbose:
        print(f"Process in-memory scalar field {dataset}")

    ds_id = add_dataset_to_archive(dataset, cur, unique_id, SCALAR_FIELD_FORMAT, mt, indent="  ", verbose=verbose)
    rep_id = add_replica_to_archive(
        host_id,
        dir_id,
        0,
        key_id,
        replica_name,
        cur,
        ds_id,
        mt,
        len(payload),
        indent="  ",
        verbose=verbose,
    )
    add_resolution_to_archive(rep_id, width, height, cur, indent="  ", verbose=verbose)
    add_scalar_field_metadata_to_archive(ds_id, metadata, cur, indent="  ", verbose=verbose)

    safe_dtype = re.sub(r"[^A-Za-z0-9_.-]+", "_", dtype)
    resname = f"{width}x{height}.{safe_dtype}.raw"
    add_file_to_archive(args, "", cur, rep_id, mt, resname, compress=False, content=payload, indent="  ")


def add_image_data(args: argparse.Namespace, cur: sqlite3.Cursor, con: sqlite3.Connection, commit: bool = True):
    long_host_name, short_host_name = get_host_name(args)
    verbose = is_verbose(args)

    host_id = add_host_name(long_host_name, short_host_name, cur, verbose=verbose)
    key_id = add_key_id(args.encryption_key_id, cur, verbose=verbose)
    rootdir = getcwd()
    dir_id = add_directory(host_id, rootdir, cur, verbose=verbose)
    if commit:
        sql_commit(con)

    process_image_data(args, cur, host_id, dir_id, key_id, long_host_name + rootdir, rootdir)
    if commit:
        sql_commit(con)


def add_scalar_field_data(args: argparse.Namespace, cur: sqlite3.Cursor, con: sqlite3.Connection):
    ensure_scalar_field_tables(cur, con)
    long_host_name, short_host_name = get_host_name(args)
    verbose = is_verbose(args)

    host_id = add_host_name(long_host_name, short_host_name, cur, verbose=verbose)
    key_id = add_key_id(args.encryption_key_id, cur, verbose=verbose)
    rootdir = getcwd()
    dir_id = add_directory(host_id, rootdir, cur, verbose=verbose)
    sql_commit(con)

    process_scalar_field_data(args, cur, host_id, dir_id, key_id, long_host_name + rootdir, rootdir)
    sql_commit(con)


# pylint: disable=too-many-statements
def archive_dataset(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    con: sqlite3.Connection,
    indent: str = "",
) -> int:
    # Find dataset
    res = sql_execute(cur, f'select rowid, fileformat from dataset where name = "{args.name}"')
    rows = res.fetchall()
    if len(rows) == 0:
        raise LookupError(f"Dataset not found: {args.name} ")

    datasetid: int = rows[0][0]
    fileformat: str = rows[0][1]

    # Find archive dir
    res = sql_execute(cur, f"select hostid, name from directory where rowid = {args.dirid}")
    rows = res.fetchall()
    if len(rows) == 0:
        raise LookupError(f"Directory ID not found: {args.dirid} ")

    host_id: int = rows[0][0]
    dir_name: str = rows[0][1]

    if args.archiveid is None:
        res = sql_execute(cur, f"select rowid from archive where dirid = {args.dirid}")
        rows = res.fetchall()
        if len(rows) == 0:
            raise LookupError(f"Directory {dir_name} with ID {args.dirid} is not an archival storage directory")
        archive_id = rows[0][0]
    else:
        res = sql_execute(cur, f"select rowid, dirid from archive where rowid = {args.archiveid}")
        rows = res.fetchall()
        if len(rows) == 0:
            raise LookupError(f"Archive ID {args.archiveid} is not found in the archive list")
        archive_id = args.archiveid
        dir_id = rows[0][1]
        if dir_id != args.dirid:
            raise LookupError(f"Archive ID {args.archiveid} belongs to dir ID {dir_id}, not to {args.dirid}")

    # Check replicas of dataset and see if there is conflict (need --replica option)
    orig_rep_id: int = args.replica
    if args.replica == 0:
        res = sql_execute(
            cur,
            f"select rowid, archiveid, deltime from replica where datasetid = {datasetid}",
        )
        rows = res.fetchall()
        delrows = []
        live_nonarch_rows = []
        live_arch_rows = []
        for row in rows:
            if row[2] == 0:
                if row[1] == 0:
                    live_nonarch_rows.append(row)
                else:
                    live_arch_rows.append(row)
            else:
                delrows.append(row)
        if len(live_nonarch_rows) > 1:
            raise LookupError(
                f"There are {len(live_nonarch_rows)} non-deleted, not-in-archive, replicas for this dataset. "
                f"Use --replica to identify which is archived now. Replicas: {[r[0] for r in live_nonarch_rows]}"
            )
        if len(live_nonarch_rows) + len(live_arch_rows) == 0:
            if fileformat in ("ADIOS", "HDF5"):
                raise LookupError(
                    f"There are no replicas for a {fileformat} dataset. Cannot archive without "
                    "access to the embedded metadata files of a replica"
                )
            if len(delrows) == 1:
                orig_rep_id = delrows[0][0]
            else:
                raise LookupError(
                    f"There are no replicas but {len(delrows)} deleted replicas for this {fileformat} dataset. "
                    "Use --replica to identify which deleted replica is archived."
                    f"Deleted replicas: {[r[0] for r in delrows]}"
                )
        else:
            if len(live_nonarch_rows) > 0:
                orig_rep_id = live_nonarch_rows[0][0]
            elif len(live_arch_rows) > 1:
                raise LookupError(
                    f"There are {len(live_arch_rows)} archived replicas for this dataset. "
                    f"Use --replica to identify which is archived now. Replicas: {[r[0] for r in live_arch_rows]}"
                )
            else:
                orig_rep_id = live_arch_rows[0][0]

    # get name and KeyID for selected replica
    print(f"----- select datasetid, name, modtime, keyid, size from replica where rowid = {orig_rep_id}")
    res = sql_execute(
        cur,
        f"select datasetid, name, modtime, keyid, size from replica where rowid = {orig_rep_id}",
    )
    row = res.fetchone()
    if datasetid != row[0]:
        res = sql_execute(cur, f'select name from dataset where rowid = "{row[0]}"')
        wrong_dsname = res.fetchone()[0]
        raise LookupError(f"Replica belongs to dataset {wrong_dsname}, not this dataset")
    replica_name: str = row[1]
    mt: int = row[2]
    key_id: int = row[3]
    filesize: int = row[4]

    # create new replica for this dataset
    dsname = replica_name
    if args.newpath:
        dsname = args.newpath

    rep_id = add_replica_to_archive(
        host_id,
        args.dirid,
        archive_id,
        key_id,
        dsname,
        cur,
        datasetid,
        mt,
        filesize,
        indent=indent,
    )

    if fileformat == "TEXT":
        ensure_text_storage(con)
        cur.execute(
            "INSERT OR REPLACE INTO text_storage SELECT ?, compression, lenorig FROM text_storage WHERE replicaid=?",
            (rep_id, orig_rep_id),
        )

    # if replica has Resolution, copy that to new replica
    res = sql_execute(cur, f"select x, y from resolution where replicaid = {orig_rep_id}")
    rows = res.fetchall()
    if len(rows) > 0:
        x = rows[0][0]
        y = rows[0][1]
        add_resolution_to_archive(rep_id, x, y, cur, indent=indent)

    # # if replica has Accuracy, copy that to new replica
    # res = sql_execute(cur, f"select accuracy, norm, relative from accuracy where replicaid = {orig_rep_id}")
    # rows = res.fetchall()
    # if len(rows) > 0:
    #     accuracy = rows[0][0]
    #     norm = rows[0][1]
    #     relative = rows[0][2]
    #     AddAccuracyToArchive(args, rep_id, accuracy, norm, relative, cur)

    # if --move, delete the original replica but assign embedded files to archived replica
    # otherwise, make a copy of all embedded files
    if args.move:
        sql_execute(cur, f"update repfiles set replicaid = {rep_id} where replicaid = {orig_rep_id}")
        delete_replica(args, cur, con, orig_rep_id, False, indent=indent)
    else:
        res = sql_execute(
            cur,
            f"select fileid from repfiles where replicaid = {orig_rep_id}",
        )
        files = res.fetchall()
        print(f"{indent}Copying {len(files)} files from original replica to archived one")
        for f in files:
            sql_execute(
                cur,
                "insert into repfiles (replicaid, fileid) values (?, ?) on conflict (replicaid, fileid) do nothing",
                (
                    rep_id,
                    f[0],
                ),
            )

    sql_commit(con)
    return rep_id


def delete_time_series(name: str, cur: sqlite3.Cursor, con: sqlite3.Connection):
    res = sql_execute(cur, f'select tsid from timeseries where name = "{name}"')
    rows = res.fetchall()
    if len(rows) > 0:
        ts_id = rows[-1][0]
        print(f"Remove {name} from time-series but leave datasets alone")
        res = sql_execute(cur, f'delete from timeseries where name = "{name}"')
        sql_execute(cur, f'update dataset set tsid = 0, tsorder = 0 where tsid = "{ts_id}"')
    else:
        print(f"Time series {name} was not found")
    sql_commit(con)


def add_time_series(args: argparse.Namespace, cur: sqlite3.Cursor, con: sqlite3.Connection):
    print(f"Add {args.name} to time-series")
    # we need to know if it already exists
    ts_exists = False
    res = sql_execute(cur, f'select tsid from timeseries where name = "{args.name}"')
    rows = res.fetchall()
    if len(rows) > 0:
        ts_exists = True

    # insert/update timeseries
    cur_ts = sql_execute(
        cur,
        "insert into timeseries (name) values  (?) "
        "on conflict (name) do update set name = excluded.name returning rowid",
        (args.name,),
    )
    ts_id = cur_ts.fetchone()[0]
    print(f"Time series ID = {ts_id}, already existed = {ts_exists}")

    # if --replace, "delete" the existing dataset connections
    tsorder = 0
    if args.replace:
        cur_ds = sql_execute(cur, f'update dataset set tsid = 0, tsorder = 0 where tsid = "{ts_id}"')
    else:
        # otherwise we need to know how many datasets we have already
        res = sql_execute(cur, f"select tsorder from dataset where tsid = {ts_id} order by tsorder")
        rows = res.fetchall()
        if len(rows) > 0:
            tsorder = rows[-1][0] + 1

    for dsname in args.datasets:
        cur_ds = sql_execute(
            cur,
            f"update dataset set tsid = {ts_id}, tsorder = {tsorder} "
            + f'where name = "{dsname}" returning rowid, name',
        )
        ret = cur_ds.fetchone()
        if ret is None:
            print(f"    {dsname}  Error: dataset is not in the database, skipping")
        else:
            row_id = ret[0]
            name = ret[1]
            print(f"    {name} (dataset {row_id}) tsorder = {tsorder}")
            tsorder += 1

    sql_commit(con)


def get_host_name(args: argparse.Namespace):
    if getattr(args, "s3_endpoint", None):
        longhost = args.s3_endpoint
    else:
        longhost = getfqdn()
        if longhost.startswith("login"):
            longhost = re.sub("^login[0-9]*\\.", "", longhost)
        if longhost.startswith("batch"):
            longhost = re.sub("^batch[0-9]*\\.", "", longhost)

    if args.hostname is None:
        shorthost = longhost.split(".")[0]
    else:
        shorthost = args.hostname
    return longhost, shorthost


def add_host_name(
    long_host_name,
    short_host_name,
    cur: sqlite3.Cursor,
    default_protocol: str = "",
    indent: str = "",
    verbose: bool = True,
) -> int:
    res = sql_execute(cur, 'select rowid from host where hostname = "' + short_host_name + '"')
    row = res.fetchone()
    if row is not None:
        host_id = row[0]
        if verbose:
            print(f"{indent}Found host {short_host_name} in database, rowid = {host_id}")
    else:
        cur_host = sql_execute(
            cur,
            "insert into host values (?, ?, ?, ?, ?)",
            (short_host_name, long_host_name, CURRENT_TIME, 0, default_protocol),
        )
        host_id = lastrowid_or_zero(cur_host)
        if verbose:
            print(
                f"{indent}Inserted host {short_host_name} into database, rowid = {host_id}, "
                f"longhostname = {long_host_name}"
            )
    return host_id


def add_directory(host_id: int, path: str, cur: sqlite3.Cursor, indent: str = "", verbose: bool = True) -> int:
    res = sql_execute(
        cur,
        "select rowid from directory where hostid = " + str(host_id) + ' and name = "' + path + '"',
    )
    row = res.fetchone()
    if row is not None:
        dir_id = row[0]
        if verbose:
            print(f"{indent}Found directory {path} with host_id {host_id} in database, rowid = {dir_id}")
    else:
        cur_directory = sql_execute(
            cur,
            "insert into directory values (?, ?, ?, ?)",
            (host_id, path, CURRENT_TIME, 0),
        )
        dir_id = lastrowid_or_zero(cur_directory)
        if verbose:
            print(f"{indent}Inserted directory {path} into database, rowid = {dir_id}")
    return dir_id


def add_key_id(key_id: str, cur: sqlite3.Cursor, verbose: bool = True) -> int:
    key_row_id: int = 0  # an invalid row id
    if key_id:
        res = sql_execute(cur, 'select rowid from key where keyid = "' + key_id + '"')
        row = res.fetchone()
        if row is not None:
            key_row_id = int(row[0])
            if verbose:
                print(f"Found key {key_id} in database, rowid = {key_row_id}")
        else:
            cmd = f'insert into key values ("{(key_id)}")'
            cur_key = sql_execute(cur, cmd)
            # cur_key = sql_execute(cur,"insert into key values (?)", (key_id))
            key_row_id = lastrowid_or_zero(cur_key)
            if verbose:
                print(f"Inserted key {key_id} into database, rowid = {key_row_id}")
    return key_row_id


def archive_idx_replica(
    dsname: str,
    dir_id: int,
    archive_id: int,
    replica_id: int,
    entries: dict[str, list[int]],
    cur: sqlite3.Cursor,
    con: sqlite3.Connection,
    indent: str = "",
):
    # Archive replica
    args = argparse.Namespace()
    args.name = dsname
    args.dirid = dir_id
    args.archiveid = archive_id
    args.replica = replica_id
    args.move = False
    args.newpath = ""

    archived_replica_id = archive_dataset(args, cur, con, indent=indent + "  ")
    if archived_replica_id > 0:
        for fname, entry_info in entries.items():
            # add replica and register offsets
            offset = entry_info[0]
            data_offset = entry_info[1]
            size = entry_info[2]
            sql_execute(
                cur,
                "insert into archiveidx (archiveid, replicaid, filename, offset, offset_data, size)"
                " values  (?, ?, ?, ?, ?, ?) "
                "on conflict (archiveid, replicaid, filename) do update "
                "set offset = excluded.offset, offset_data = excluded.offset_data, size = excluded.size",
                (archive_id, archived_replica_id, fname, offset, data_offset, size),
            )
        sql_commit(con)


def register_tar_images(
    tar_path: str | Path,
    archive_id: int,
    host_id: int,
    dir_id: int,
    requested_images: set[str],
    cur: sqlite3.Cursor,
    con: sqlite3.Connection,
    commit: bool = True,
) -> list[str]:
    """Register selected image members directly as replicas in a TAR archive."""
    with tarfile.open(tar_path, "r:") as archive:
        members: dict[str, tarfile.TarInfo] = {}
        for member in archive.getmembers():
            if not member.isfile():
                continue
            if member.name in members and member.name in requested_images:
                raise ValueError(f"Duplicate TAR member path: {member.name}")
            if member.name in requested_images:
                members[member.name] = member
        missing = requested_images.difference(members)
        if missing:
            raise ValueError(f"Image members are missing from TAR: {', '.join(sorted(missing))}")

        result: list[str] = []
        for member_name in sorted(requested_images):
            member = members[member_name]
            normalized = PurePosixPath(member_name)
            if normalized.is_absolute() or ".." in normalized.parts or normalized.as_posix() != member_name:
                raise ValueError(f"Unsafe or non-normalized TAR member path: {member_name}")
            source = archive.extractfile(member)
            if source is None:
                raise ValueError(f"Could not read TAR image member: {member_name}")
            try:
                with Image.open(source) as image:
                    image.load()
                    width, height = image.size
            except (UnidentifiedImageError, OSError) as exc:
                raise ValueError(f"TAR member is not a supported image: {member_name}") from exc

            existing = sql_execute(cur, "select rowid from dataset where name = ?", (member_name,))
            if existing.fetchone() is not None:
                raise ValueError(f"Dataset already exists in campaign: {member_name}")

            unique_id = uuid.uuid3(uuid.NAMESPACE_URL, f"{Path(tar_path).resolve()}#{member_name}").hex
            dataset_id = add_dataset_to_archive(member_name, cur, unique_id, "IMAGE", member.mtime, verbose=False)
            replica_id = add_replica_to_archive(
                host_id,
                dir_id,
                archive_id,
                0,
                member_name,
                cur,
                dataset_id,
                member.mtime,
                member.size,
                verbose=False,
            )
            add_resolution_to_archive(replica_id, width, height, cur, verbose=False)
            sql_execute(
                cur,
                "insert into archiveidx (archiveid, replicaid, filename, offset, offset_data, size) "
                "values (?, ?, '', ?, ?, ?)",
                (archive_id, replica_id, member.offset, member.offset_data, member.size),
            )
            result.append(member_name)

    if commit:
        sql_commit(con)
    return result


def archive_idx(
    args: argparse.Namespace,
    archive_id: int,
    cur: sqlite3.Cursor,
    con: sqlite3.Connection,
    indent: str = "",
):
    try:
        # pylint: disable=consider-using-with
        csvfile = open(args.tarfileidx, newline="", encoding="utf8")
        reader = csv.reader(csvfile)
    except FileNotFoundError:
        raise FileNotFoundError(f"File '{args.tarfileidx}' not found.") from None
    except Exception as e:
        raise EnvironmentError(f"Error occurred when opening '{args.tarfileidx}': {e}") from e

    # Find archive dir
    res = sql_execute(cur, f"select dirid, tarname from archive where rowid = {archive_id}")
    rows = res.fetchall()
    if len(rows) == 0:
        raise LookupError(f"Archive ID not found: {archive_id}")

    dir_id: int = rows[0][0]
    tarname: str = rows[0][1]
    if not tarname:
        raise LookupError(f"Directory.Archive {dir_id}.{archive_id} is not a TAR archive.")

    line_number = 0
    readnext = True
    while True:
        if readnext:
            row = next(reader, None)
            if row is not None:
                line_number += 1
        else:
            readnext = True
        if row is None:
            break

        # print(f"{line_number}: {row}")
        if len(row) not in (5, 6):
            print(
                f"{indent}  Warning: Line {line_number} in {args.tarfileidx} does not have 5 or 6 elements. "
                f"Found {len(row)}. Skip."
            )
            continue
        entrytype = int(row[0].strip())
        if entrytype not in (0, 5):  # process only Regular and Directory entries
            continue
        offset = int(row[1].strip())
        data_offset = int(row[2].strip())
        size = int(row[3].strip())
        archivename = row[4].strip()

        # find (first non-deleted) replica of dataset that matches the name
        res = sql_execute(
            cur,
            f"select rowid, datasetid, hostid, dirid, size from replica where name = '{archivename}' and deltime = 0",
        )
        replica_row = res.fetchone()
        if replica_row is None:
            if args.verbose:
                print(f"{indent}  No suitable replica of {archivename} found. Skip")
            continue
        replica_id: int = replica_row[0]
        replica_dataset_id: int = replica_row[1]
        replica_host_id: int = replica_row[2]
        replica_dir_id: int = replica_row[3]
        replica_size: int = replica_row[4]
        print(f"{indent}Replica id = {replica_id} on host {replica_host_id}, dir {replica_dir_id}")

        # find dataset of this replica
        res = sql_execute(
            cur,
            f"select name, fileformat from dataset where rowid = '{replica_dataset_id}'",
        )
        dsrow = res.fetchone()
        dsname = dsrow[0]
        fileformat: str = dsrow[1]
        print(f"{indent}  Dataset {replica_dataset_id:<5} {dsname}")

        entries: dict = {"": [offset, data_offset, size]}
        if entrytype == TARTYPES["reg"]:
            if size == replica_size:
                archive_idx_replica(
                    dsname,
                    dir_id,
                    archive_id,
                    replica_id,
                    entries,
                    cur,
                    con,
                    indent=indent + "  ",
                )
            else:
                print(
                    f"{indent}  The replica size ({replica_size}) does not match the size "
                    f"in the TAR file ({size}). Skip"
                )

        elif entrytype == TARTYPES["dir"] and fileformat == "ADIOS":
            # it's a directory for ADIOS datasets, process its entries
            while True:
                row = next(reader, None)
                if row is None:
                    break
                line_number += 1
                entrytype = int(row[0].strip())
                offset = int(row[1].strip())
                data_offset = int(row[2].strip())
                size = int(row[3].strip())
                entryname: str = row[4].strip()
                if not entryname.startswith(archivename):
                    break
                if entrytype == TARTYPES["reg"]:
                    # a file inside the ADIOS dataset
                    fname = entryname[len(archivename) + 1 :]
                    entries[fname] = [offset, data_offset, size]
            # we have a row unprocessed or None, skip reading at the beginning of the loop
            readnext = False
            archive_idx_replica(
                dsname,
                dir_id,
                archive_id,
                replica_id,
                entries,
                cur,
                con,
                indent=indent + "  ",
            )
    csvfile.close()


def check_archival_storage_system_name(system: str):
    s = system.lower()
    if s not in ("https", "http", "ftp", "s3", "kronos", "hpss", "fs"):
        raise ValueError("Archival storage system/protocol must be one of:Kronos, HPSS, HTTPS, S3, HTTP, FTP")


def add_archival_storage(
    args: argparse.Namespace, cur: sqlite3.Cursor, con: sqlite3.Connection, commit: bool = True
) -> tuple[int, int, int]:
    """return tuple [hostid, directoryid, archiveid]"""
    protocol = args.system.lower()
    if protocol not in ("https", "http", "ftp", "s3"):
        protocol = ""

    print(f"Add archival storage host = {args.host}, directory = {args.directory}, archive system {args.system}")
    print(f"                     tarfile = {args.tarfilename} taridx = {args.tarfileidx}")

    host_id = add_host_name(args.longhostname, args.host, cur, protocol, indent="  ")
    dir_id = add_directory(host_id, args.directory, cur, indent="  ")
    notes = None
    if args.note:
        try:
            with open(args.note, "rb") as f:
                notes = f.read()
        except IOError as e:
            print(f"WARNING: Failed to read notes from {args.note}: {e.strerror}.")
            notes = None
    tarname = ""
    if args.tarfilename:
        tarname = args.tarfilename
        print(f"  Adding a TAR file: {tarname}")

    res = sql_execute(
        cur,
        "select rowid from archive where dirid = " + str(dir_id) + ' and tarname = "' + tarname + '"',
    )
    row = res.fetchone()
    if row is not None:
        archive_id = row[0]
        print(f"  Found archive already in the database, rowid = {archive_id}")
    else:
        cur_archive = sql_execute(
            cur,
            "insert into archive (dirid, tarname, system, notes) values  (?, ?, ?, ?) ",
            (dir_id, tarname, args.system, notes),
        )
        archive_id = lastrowid_or_zero(cur_archive)
        if commit:
            sql_commit(con)

    if archive_id == 0:
        print("  ERROR: Could not insert information into table 'archive' for some reason")
    elif args.tarfileidx:
        archive_idx(args, archive_id, cur, con, indent="  ")

    return host_id, dir_id, archive_id


def update(args: argparse.Namespace, cur: sqlite3.Cursor, con: sqlite3.Connection):
    long_host_name, short_host_name = get_host_name(args)
    verbose = is_verbose(args) if args.command in {"image", "video"} else True

    host_id = add_host_name(long_host_name, short_host_name, cur, verbose=verbose)
    key_id = add_key_id(args.encryption_key_id, cur, verbose=verbose)

    if args.remote_data and getattr(args, "s3_bucket", None) is not None:
        rootdir = args.s3_bucket
    else:
        rootdir = getcwd()

    dir_id = add_directory(host_id, rootdir, cur, verbose=verbose)
    sql_commit(con)

    if args.command == "data":
        process_data(args, cur, host_id, dir_id, key_id, long_host_name + rootdir, rootdir)
    elif args.command == "text":
        process_text_files(args, cur, host_id, dir_id, key_id, long_host_name + rootdir, rootdir)
    elif args.command == "image":
        process_image(args, cur, host_id, dir_id, key_id, long_host_name + rootdir, rootdir)
    elif args.command == "video":
        process_video(args, cur, host_id, dir_id, key_id, long_host_name + rootdir, rootdir)

    sql_commit(con)


def create_tables(campaign_file_name: str, con: sqlite3.Connection, *, history: bool = True):
    print(f"Create new archive {campaign_file_name}")
    cur = con.cursor()
    sql_execute(cur, "create table info(id TEXT, name TEXT, version TEXT, modtime INT)")
    sql_commit(con)
    sql_execute(
        cur,
        "insert into info values (?, ?, ?, ?)",
        ("ACA", "ADIOS Campaign Archive", ACA_VERSION, CURRENT_TIME),
    )

    sql_execute(cur, "create table key" + "(keyid TEXT PRIMARY KEY)")
    sql_execute(
        cur,
        "create table host"
        + "(hostname TEXT PRIMARY KEY, longhostname TEXT, modtime INT, deltime INT, default_protocol TEXT)",
    )
    sql_execute(
        cur,
        "create table directory" + "(hostid INT, name TEXT, modtime INT, deltime INT, PRIMARY KEY (hostid, name))",
    )
    sql_execute(
        cur,
        "create table timeseries" + "(tsid INTEGER PRIMARY KEY, name TEXT UNIQUE)",
    )
    sql_execute(
        cur,
        "create table dataset"
        + "(name TEXT, uuid TEXT, modtime INT, deltime INT, fileformat TEXT, tsid INT, tsorder INT"
        + ", PRIMARY KEY (name))",
    )
    sql_execute(
        cur,
        "create table replica"
        + "(datasetid INT, hostid INT, dirid INT, archiveid INT, name TEXT, modtime INT, deltime INT"
        + ", keyid INT, size INT"
        + ", PRIMARY KEY (datasetid, hostid, dirid, archiveid, name))",
    )
    sql_execute(
        cur,
        "create table file"
        + "(fileid INTEGER PRIMARY KEY, name TEXT, compression INT, lenorig INT"
        + ", lencompressed INT, modtime INT, checksum TEXT, data BLOB)",
    )
    sql_execute(
        cur,
        "create table repfiles" + "(replicaid INT, fileid INT, PRIMARY KEY (replicaid, fileid))",
    )
    sql_execute(
        cur,
        "create table accuracy" + "(replicaid INT, accuracy REAL, norm REAL, relative INT, PRIMARY KEY (replicaid))",
    )
    sql_execute(
        cur,
        "create table resolution" + "(replicaid INT, x INT, y INT, PRIMARY KEY (replicaid))",
    )
    sql_execute(
        cur,
        "create table archive" + "(dirid INT, tarname TEXT,system TEXT, notes BLOB, PRIMARY KEY (dirid, tarname))",
    )
    ensure_visualization_tables(cur, con)
    ensure_scalar_field_tables(cur, con)
    create_provenance_tables(cur)
    ensure_text_storage(con)
    sql_execute(
        cur,
        "create table archiveidx"
        + "(archiveid INT, replicaid INT, filename TEXT, offset INT, offset_data INT, size INT"
        + ", PRIMARY KEY (archiveid, replicaid, filename))",
    )
    sql_commit(con)
    from .merge import initialize_connection, install_history  # pylint: disable=import-outside-toplevel

    if history:
        install_history(con)
    else:
        create_publication_mode(con)
        initialize_connection(con)
    con.commit()
    cur.close()
    while not exists(campaign_file_name):
        sleep(0.1)


def delete_dataset_if_empty(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    con: sqlite3.Connection,
    datasetid: int,
    indent: str,
):
    print(f"{indent}Check if dataset {datasetid} still has replicas")
    res = sql_execute(
        cur,
        "select rowid from replica " + f" where datasetid = {datasetid} and deltime = 0",
    )
    replicas = res.fetchall()
    if len(replicas) == 0:
        print("{indent}  Dataset without replicas found. Deleting.")
        sql_execute(
            cur,
            f"update dataset set deltime = {CURRENT_TIME} " + f"where rowid = {datasetid}",
        )


def delete_replica(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    con: sqlite3.Connection,
    repid: int,
    delete_empty_dataset: bool,
    indent: str = "",
):
    print(f"{indent}delete replica with id {repid}")
    res = sql_execute(cur, "select datasetid, hostid, dirid from replica " + f"where rowid = {repid}")
    replicas = res.fetchall()
    datasetid = 0
    for rep in replicas:
        datasetid = rep[0]
        sql_execute(
            cur,
            f"update replica set deltime = {CURRENT_TIME} " + f"where rowid = {repid}",
        )
    if delete_empty_dataset:
        sql_execute(cur, f"delete from repfiles where replicaid = {repid}")
        sql_execute(cur, "delete from file where fileid not in (select fileid from repfiles)")
        delete_dataset_if_empty(args, cur, con, datasetid, indent=indent + "  ")


def delete_dataset(
    args: argparse.Namespace,
    cur: sqlite3.Cursor,
    con: sqlite3.Connection,
    name: str = "",
    uniqueid: str = "",
):
    if len(name) > 0:
        print(f"Delete dataset with name {name}")
        cur_ds = sql_execute(
            cur,
            f'update dataset set deltime = {CURRENT_TIME} where name = "{name}" returning rowid',
        )
    elif len(uniqueid) > 0:
        print(f"Delete dataset with uuid = {uniqueid}")
        cur_ds = sql_execute(
            cur,
            f'update dataset set deltime = {CURRENT_TIME} where uuid = "{uniqueid}" returning rowid',
        )
    else:
        raise LookupError("delete_dataset() requires name or unique id")

    row_id = cur_ds.fetchone()[0]
    res = sql_execute(
        cur_ds,
        "select rowid from replica " + f" where datasetid = {row_id} and deltime = 0",
    )
    replicas = res.fetchall()
    for rep in replicas:
        delete_replica(args, cur, con, rep[0], False)


def delete(args: argparse.Namespace, cur: sqlite3.Cursor, con: sqlite3.Connection):
    if args.uuid is not None:
        for uid in args.uuid:
            delete_dataset(args, cur, con, uniqueid=uid)
            sql_commit(con)

    if args.name is not None:
        for name in args.name:
            delete_dataset(args, cur, con, name=name)
            sql_commit(con)

    if args.replica is not None:
        for repid in args.replica:
            delete_replica(args, cur, con, repid, True)
            sql_commit(con)
