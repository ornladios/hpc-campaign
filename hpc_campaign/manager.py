#!/usr/bin/env python3

# pylint: disable=too-many-lines
# pylint: disable=import-error
# pylint: disable=too-many-arguments
# pylint: disable=too-many-locals
# pylint: disable=unused-argument
# pylint: disable=too-many-positional-arguments

import argparse
import json
import math
import mimetypes
import sqlite3
import sys
import zlib
from collections.abc import Mapping, Sequence
from io import BytesIO
from os.path import exists
from pathlib import Path
from time import time_ns
from typing import TypedDict
from uuid import UUID

import adios2  # type: ignore[import-untyped]
import h5py
import nacl.secret
import numpy as np
import yaml
from PIL import Image as PILImage
from prov.model import ProvDocument, QualifiedName

from .campaign_mode import history_enabled
from .image_publication import publish_image, publish_video
from .info import InfoResult, collect_info, print_image_associations, print_info
from .key import read_key
from .manager_args import ArgParser
from .manager_funcs import (
    add_archival_storage,
    add_image_data,
    add_scalar_field_data,
    add_time_series,
    add_visualization_sequence,
    archive_dataset,
    check_archival_storage_system_name,
    create_tables,
    delete_dataset,
    delete_replica,
    delete_time_series,
    probe_video_frame_count,
    register_tar_images,
    set_default_args,
    update,
)
from .merge import MergeResult, initialize_connection, merge_archive
from .merge import remove_history as remove_merge_history
from .prov_store import ProvDocumentInfo, ProvStore
from .provenance import ActivityResult, CampaignProvenance
from .schema import SchemaInterpretationError, interpret_campaign_schema_layout
from .upgrade import upgrade_aca
from .utils import (
    check_campaign_store,
    sql_commit,
    sql_error_list,
)

CURRENT_TIME = time_ns()
_CAMPAIGN_SCHEMA_NAME = "__campaign_schema.yaml"


class _ImageTarSequenceRequired(TypedDict):
    name: str
    vis_type: str
    items: Sequence[str | Mapping[str, object]]


class ImageTarSequence(_ImageTarSequenceRequired, total=False):
    """Visualization sequence fields accepted by ``Manager.add_image_tar``."""

    variables: Sequence[object]
    source_dataset: str
    source_files: Sequence[str | Mapping[str, str]]
    thumbnail_name: str
    thumbnail_uuid: str
    metadata: object
    replace: bool


class Manager:  # pylint: disable=too-many-public-methods
    """Manager API for campaign archives."""

    def __init__(
        self,
        archive: str,
        hostname: str = "",
        campaign_store: str = "",
        keyfile: str = "",
        verbose: int = 0,
        *,
        no_history: bool = False,
    ):
        """
        Create Manager object for a campaign archive
        :param archive: The name of the campaign archive (relative path under campaign_store)
        :param hostname: Optional hostname, default is from ~/.config/hpc-campaign/config.yaml, or
           the return value of gethostname.
        :param campaign_store: Optional base path for all campaign archives, default is from
            ~/.config/hpc-campaign/config.yaml.
        :param keyfile: Optional encryption key to encrypt all metadata inside the campaign archive.
            Only applied to the operations in this session, existing information is not encrypted.
        :param verbose: Optional verbose for printing debug information if verbose > 0
        :param no_history: Create a publication archive without merge history. Persistent on reopen.
        """

        if not archive:
            raise ValueError("Manager requires an archive path")

        self.args: argparse.Namespace = argparse.Namespace(archive=archive)
        self.args.no_history = no_history
        self.args.verbose = verbose
        self.args.campaign_store = campaign_store
        self.args.hostname = hostname
        self.args.keyfile = keyfile
        self.args = set_default_args(self.args)
        self._apply_encryption_key()
        check_campaign_store(self.args.campaign_store, False)
        self.con: sqlite3.Connection
        self.cur: sqlite3.Cursor
        self.connected = False

    def _apply_encryption_key(self):
        if self.args.keyfile:
            key = read_key(self.args.keyfile)
            # ask for password at this point
            self.args.encryption_key = key.get_decrypted_key()
            self.args.encryption_key_id = key.id
        else:
            self.args.encryption_key = None
            self.args.encryption_key_id = None

    def _build_command_args(self, command: str, updates: dict | None = None) -> argparse.Namespace:
        cmd_args = argparse.Namespace(**vars(self.args))
        cmd_args.command = command
        if updates:
            for key, value in updates.items():
                setattr(cmd_args, key, value)
        return cmd_args

    def _wipe_aca(self):
        self.cur.execute("PRAGMA foreign_keys = OFF;")
        objects = self.cur.execute("""
            SELECT type, name
            FROM sqlite_master
            WHERE name NOT LIKE 'sqlite_%';
        """).fetchall()

        for obj_type, name in objects:
            self.cur.execute(f'DROP {obj_type.upper()} IF EXISTS "{name}";')

        self.con.commit()
        self.con.execute("VACUUM;")

    def open(self, create=False, truncate=False):
        """
        Open/create an ACA campaign archive
        :param create: if True create new archive if it does not exists. Default is to throw an error.
        :param truncate: if True and archive already exists, remove all content of the archive first.
        """
        fileexists = exists(self.args.campaign_file_name)
        if not create and not fileexists:
            raise FileNotFoundError(f"archive {self.args.campaign_file_name} does not exist")

        self.con = sqlite3.connect(self.args.campaign_file_name)
        try:
            if fileexists and not truncate and self.args.no_history and history_enabled(self.con):
                raise ValueError("--no-history requires a new archive; existing history is preserved")
            initialize_connection(self.con)
        except Exception:
            self.con.close()
            raise
        self.con.row_factory = sqlite3.Row
        self.cur = self.con.cursor()
        self.connected = True

        if truncate:
            self._wipe_aca()

        if not fileexists or truncate:
            create_tables(self.args.campaign_file_name, self.con, history=not self.args.no_history)

    @property
    def history_enabled(self) -> bool:
        """Whether this archive records merge history (persisted in the file)."""
        if not self.connected:
            self.open()
        return history_enabled(self.con)

    def close(self):
        """
        Close the ACA campaign archive.
        All operations have committed their changes, so close is only for freeing up database resources.
        """
        if self.connected:
            self.cur.close()
            self.con.close()
            self.connected = False

    def remove_history(self, *, confirm: bool = False) -> None:
        """Permanently disable history and merging, then reclaim SQLite space.

        Explicit confirmation is required for the irreversible history removal.
        If vacuum fails, removal is already committed; vacuum can be retried.
        """
        if not confirm:
            raise ValueError("Removing history permanently disables merging; pass confirm=True to proceed")
        if not self.connected:
            self.open(create=False, truncate=False)
        remove_merge_history(self.con)
        self.vacuum()

    def vacuum(self) -> None:
        """Compact an existing archive without committing pending changes."""
        if not self.connected:
            self.open(create=False, truncate=False)
        if self.con.in_transaction:
            raise RuntimeError("Cannot vacuum an archive with an active transaction")
        self.con.execute("VACUUM")

    def info(
        self,
        list_replicas: bool = False,
        list_files: bool = False,
        show_deleted: bool = False,
        show_checksum: bool = False,
    ) -> InfoResult:
        args = self._build_command_args(
            "info",
            {
                "list_replicas": list_replicas,
                "list_files": list_files,
                "show_deleted": show_deleted,
                "show_checksum": show_checksum,
            },
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        info_data = collect_info(args, self.con)
        return info_data

    def data(self, files: list[str | Path] | str | Path, name: str | None = None):
        file_list = self.normalize_files(files)
        if name is not None and len(file_list) > 1:
            raise ValueError("Invalid arguments for data: when using --name <name>, only one data file is allowed")
        cmd_args = self._build_command_args("data", {"files": file_list, "name": name})
        if not self.connected:
            self.open(create=True, truncate=False)
        update(cmd_args, self.cur, self.con)

    def tar(
        self,
        file: str | Path,
        index: str | Path | None = None,
        *,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        host: str | None = None,
        directory: str | None = None,
        protocol: str = "fs",
        vacuum: bool = True,
    ):
        """Add TAR members as replicas; optional index rows may end with ``embed``."""
        from .tar_import import import_tar  # pylint: disable=import-outside-toplevel

        if not self.connected:
            self.open(create=True, truncate=False)
        import_tar(self, file, index, include_patterns, exclude_patterns, host, directory, protocol)
        if vacuum:
            self.vacuum()

    def text(self, files: list[str | Path] | str | Path, name: str | None = None, store: bool = False):
        file_list = self.normalize_files(files)
        if name is not None and len(file_list) > 1:
            raise ValueError("Invalid arguments for text: when using --name <name>, only one text file is allowed")
        cmd_args = self._build_command_args(
            "text",
            {"files": file_list, "name": name, "store": store},
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        update(cmd_args, self.cur, self.con)

    def set_schema(self, schema_file: str | Path):
        schema_path = Path(schema_file).expanduser()
        if not schema_path.is_file():
            raise FileNotFoundError(f"Schema file not found: {schema_path}")
        if schema_path.stat().st_size == 0:
            raise ValueError(f"Schema file is empty: {schema_path}")
        cmd_args = self._build_command_args(
            "text",
            {
                "files": [str(schema_path)],
                "name": _CAMPAIGN_SCHEMA_NAME,
                "store": True,
                "filename_as_recorded": _CAMPAIGN_SCHEMA_NAME,
            },
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        update(cmd_args, self.cur, self.con)

    def validate_schema(self) -> dict:
        if not self.connected:
            self.open(create=False, truncate=False)

        schema_text = self._read_embedded_schema_text()
        try:
            schema = yaml.safe_load(schema_text)
        except yaml.YAMLError as exc:
            raise SchemaInterpretationError(f"Invalid {_CAMPAIGN_SCHEMA_NAME}: {exc}") from exc
        if not isinstance(schema, dict):
            raise SchemaInterpretationError(f"{_CAMPAIGN_SCHEMA_NAME} must contain a mapping")

        return interpret_campaign_schema_layout(
            schema,
            datasets=self._live_dataset_names(),
            timeseries=self._time_series_membership(),
        )

    def _read_embedded_schema_text(self) -> str:
        row = self.cur.execute(
            """
            select
              r.keyid as keyid,
              f.compression as compression,
              f.data as data
            from dataset as d
            join replica as r on r.datasetid = d.rowid
            join repfiles as rf on rf.replicaid = r.rowid
            join file as f on f.fileid = rf.fileid
            where d.name = ? and d.fileformat = 'TEXT' and d.deltime = 0 and r.deltime = 0
            order by r.rowid desc, f.fileid desc
            limit 1
            """,
            (_CAMPAIGN_SCHEMA_NAME,),
        ).fetchone()

        if row is None:
            raise FileNotFoundError(f"{_CAMPAIGN_SCHEMA_NAME} is not stored in this campaign")

        data = bytes(row["data"])
        key_id = int(row["keyid"])
        if key_id > 0:
            if not self.args.encryption_key:
                raise SchemaInterpretationError(
                    f"{_CAMPAIGN_SCHEMA_NAME} is encrypted; open Manager with keyfile to validate"
                )
            box = nacl.secret.SecretBox(self.args.encryption_key)
            data = box.decrypt(data)

        if int(row["compression"]):
            data = zlib.decompress(data)

        return data.decode("utf-8")

    def _live_dataset_names(self) -> list[str]:
        rows = self.cur.execute(
            """
            select name
            from dataset
            where deltime = 0 and name != ?
            order by name
            """,
            (_CAMPAIGN_SCHEMA_NAME,),
        ).fetchall()
        return [str(row["name"]) for row in rows]

    def _time_series_membership(self) -> dict[str, list[str]]:
        rows = self.cur.execute(
            """
            select t.name as timeseries_name, d.name as dataset_name
            from timeseries as t
            join dataset as d on d.tsid = t.tsid
            where d.deltime = 0
            order by t.name, d.tsorder
            """
        ).fetchall()

        membership: dict[str, list[str]] = {}
        for row in rows:
            membership.setdefault(str(row["timeseries_name"]), []).append(str(row["dataset_name"]))
        return membership

    def image(
        self,
        file_path: str | Path,
        name: str | None = None,
        store: bool = False,
        thumbnail: list[int] | tuple[int, int] | None = None,
        verbose: int | None = None,
    ):
        file_path = str(file_path)
        thumb_value = None
        if thumbnail is not None:
            thumb_value = [int(thumbnail[0]), int(thumbnail[1])]
        cmd_args = self._build_command_args(
            "image",
            {
                "file": file_path,
                "name": name,
                "store": store,
                "thumbnail": thumb_value,
                "verbose": self.args.verbose if verbose is None else int(verbose),
            },
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        update(cmd_args, self.cur, self.con)

    def video(
        self,
        file_path: str | Path,
        *,
        name: str,
        variables,
        vis_type: str,
        time_range: tuple[float, float] | None = None,
        time_variable: str | tuple[str, str] | None = None,
        time_indices: Sequence[int] | None = None,
        frame_times: Sequence[float] | None = None,
        time_unit: str = "s",
        mime_type: str | None = None,
        frame_count: int | None = None,
        source_dataset: str | None = None,
        sequence_name: str | None = None,
        store: bool = False,
        replace: bool = False,
    ) -> int:
        """Register a video dataset and its physical-time visualization mapping.

        ``time_variable`` identifies a campaign dataset and variable. The
        variable is read from an accessible local replica, and ``time_indices``
        chooses one value for each video frame.
        """
        path = Path(file_path).expanduser()
        if not path.is_file():
            raise FileNotFoundError(f"Video file not found: {path}")
        if not name or not str(name).strip():
            raise ValueError("video requires a non-empty dataset name")

        if not self.connected:
            self.open(create=True, truncate=False)

        resolved_frame_count = self._resolve_video_frame_count(path, frame_count)
        metadata = self._video_time_metadata(
            resolved_frame_count,
            time_range=time_range,
            time_variable=time_variable,
            time_indices=time_indices,
            frame_times=frame_times,
            time_unit=time_unit,
            source_dataset=source_dataset,
            mime_type=mime_type,
            filename=path.name,
        )

        update(
            self._build_command_args(
                "video",
                {"file": str(path), "name": str(name), "store": bool(store)},
            ),
            self.cur,
            self.con,
        )

        if sequence_name is None:
            sequence_name = str(Path(name).parent)
            if sequence_name == ".":
                sequence_name = str(name)
        return self.visualization_sequence(
            name=sequence_name,
            vis_type=vis_type,
            variables=variables,
            source_dataset=source_dataset,
            items=[{"type": "VIDEO", "name": str(name), "metadata": metadata}],
            metadata={"time_mode": "physical_time", "time_unit": str(time_unit)},
            replace=replace,
        )

    @staticmethod
    def _resolve_video_frame_count(path: Path, frame_count: int | None) -> int:
        resolved_count = int(frame_count) if frame_count is not None else probe_video_frame_count(path)
        if resolved_count is None:
            raise ValueError("Could not determine video frame count; install ffprobe or pass frame_count")
        if resolved_count <= 0:
            raise ValueError("frame_count must be positive")
        return resolved_count

    def _video_time_metadata(
        self,
        frame_count: int,
        *,
        time_range: Sequence[float] | None,
        time_variable: str | tuple[str, str] | None,
        time_indices: Sequence[int] | None,
        frame_times: Sequence[float] | None,
        time_unit: str,
        source_dataset: str | None,
        mime_type: str | None,
        filename: str,
    ) -> dict:
        resolved_times, time_source = self._resolve_video_timing(
            frame_count,
            time_range=time_range,
            time_variable=time_variable,
            time_indices=time_indices,
            frame_times=frame_times,
            source_dataset=source_dataset,
        )
        if not str(time_unit).strip():
            raise ValueError("time_unit must be non-empty")

        metadata = {
            "time_mode": "physical_time",
            "time_values": resolved_times,
            "time_unit": str(time_unit),
            "frame_count": frame_count,
            "time_source": time_source,
        }
        resolved_mime_type = str(mime_type or mimetypes.guess_type(filename)[0] or "").strip()
        if resolved_mime_type:
            metadata["mime_type"] = resolved_mime_type
        return metadata

    def _resolve_video_timing(
        self,
        frame_count: int,
        *,
        time_range: Sequence[float] | None,
        time_variable: str | tuple[str, str] | None,
        time_indices: Sequence[int] | None,
        frame_times: Sequence[float] | None,
        source_dataset: str | None,
    ) -> tuple[list[float], dict]:
        timing_modes = sum(value is not None for value in (time_range, frame_times, time_indices))
        if timing_modes != 1:
            raise ValueError("Specify exactly one of time_range, time_indices, or frame_times")
        if time_range is not None:
            if time_variable is not None:
                raise ValueError("time_variable may only be used with time_indices")
            return self._video_times_from_range(time_range, frame_count)
        if time_indices is not None:
            if time_variable is None:
                raise ValueError("time_indices requires time_variable")
            return self._video_times_from_indices(
                time_variable,
                time_indices,
                frame_count,
                source_dataset,
            )
        if time_variable is not None:
            raise ValueError("time_variable may only be used with time_indices")
        if frame_times is None:
            raise ValueError("Specify frame_times when using explicit video timing")
        return self._normalize_video_times(frame_times, frame_count), {"kind": "explicit"}

    @staticmethod
    def _normalize_video_times(values: Sequence[float], frame_count: int) -> list[float]:
        result = [float(value) for value in values]
        if len(result) != frame_count:
            raise ValueError(f"Video timing requires one time per frame ({frame_count}); received {len(result)}")
        if any(not math.isfinite(value) for value in result):
            raise ValueError("Video frame times must be finite numbers")
        if any(result[index + 1] < result[index] for index in range(len(result) - 1)):
            raise ValueError("Video frame times must be non-decreasing")
        return result

    @classmethod
    def _video_times_from_range(cls, time_range: Sequence[float], frame_count: int) -> tuple[list[float], dict]:
        if len(time_range) != 2:
            raise ValueError("time_range must contain (t_min, t_max)")
        t_min, t_max = (float(value) for value in time_range)
        if not math.isfinite(t_min) or not math.isfinite(t_max) or t_max < t_min:
            raise ValueError("time_range must contain finite values with t_max >= t_min")
        if frame_count == 1:
            if t_min != t_max:
                raise ValueError("A one-frame video requires equal time_range endpoints")
            times = [t_min]
        else:
            delta = (t_max - t_min) / (frame_count - 1)
            times = [t_min + index * delta for index in range(frame_count)]
        return times, {"kind": "range", "t_min": t_min, "t_max": t_max}

    def _video_times_from_indices(
        self,
        time_variable: str | tuple[str, str],
        time_indices: Sequence[int],
        frame_count: int,
        source_dataset: str | None,
    ) -> tuple[list[float], dict]:
        if isinstance(time_variable, (list, tuple)):
            if len(time_variable) != 2:
                raise ValueError("time_variable tuple must be (dataset_name, variable_name)")
            time_dataset, time_variable_name = str(time_variable[0]), str(time_variable[1])
        else:
            if not source_dataset:
                raise ValueError("A string time_variable requires source_dataset")
            time_dataset, time_variable_name = str(source_dataset), str(time_variable)
        indices = [int(index) for index in time_indices]
        if len(indices) != frame_count:
            raise ValueError(f"time_indices requires one index per frame ({frame_count}); received {len(indices)}")
        source_values = self._read_campaign_time_values(time_dataset, time_variable_name)
        if any(index < 0 or index >= len(source_values) for index in indices):
            raise ValueError("time_indices contains an index outside time_values")
        times = self._normalize_video_times([source_values[index] for index in indices], frame_count)
        source = {
            "kind": "variable",
            "variable": {"dataset": time_dataset, "name": time_variable_name},
            "indices": indices,
        }
        return times, source

    def _read_campaign_time_values(self, dataset_name: str, variable_name: str) -> list[float]:
        rows = self.cur.execute(
            """
            select dir.name as directory, rep.name as replica, d.fileformat as fileformat
            from dataset as d
            join replica as rep on rep.datasetid = d.rowid and rep.deltime = 0
            join directory as dir on dir.rowid = rep.dirid and dir.deltime = 0
            where d.name = ? and d.deltime = 0
            order by rep.rowid
            """,
            (dataset_name,),
        ).fetchall()
        if not rows:
            raise LookupError(f"Time variable dataset not found: {dataset_name}")

        local_path = next(
            (
                Path(row["directory"]) / str(row["replica"])
                for row in rows
                if (Path(row["directory"]) / str(row["replica"])).exists()
            ),
            None,
        )
        if local_path is None:
            raise FileNotFoundError(f"No accessible local replica for time variable dataset: {dataset_name}")

        file_format = str(rows[0]["fileformat"])
        if file_format == "ADIOS":
            with adios2.FileReader(str(local_path)) as reader:
                available = reader.available_variables()
                candidates = (variable_name, f"{dataset_name}/{variable_name}")
                resolved_name = next((name for name in candidates if name in available), variable_name)
                variable = reader.inquire_variable(resolved_name)
                step_count = int(available[resolved_name]["AvailableStepsCount"])
                values = reader.read(variable, step_selection=[0, step_count])
        elif file_format == "HDF5":
            with h5py.File(local_path, "r") as input_file:
                values = np.asarray(input_file[variable_name])
        else:
            raise ValueError(f"Time variable dataset must be ADIOS or HDF5, not {file_format}")

        values = np.asarray(values).reshape(-1)
        if values.size == 0:
            raise ValueError(f"Time variable is empty: {dataset_name}/{variable_name}")
        return [float(value) for value in values]

    def image_data(
        self,
        data: bytes,
        image_format: str,
        name: str | None = None,
        thumbnail: list[int] | tuple[int, int] | None = None,
        replica_name: str | None = None,
        store: bool = True,
        verbose: int | None = None,
    ):
        if not store:
            raise ValueError("image_data requires store=True because in-memory images have no external replica path")

        thumb_value = None
        if thumbnail is not None:
            thumb_value = [int(thumbnail[0]), int(thumbnail[1])]
        cmd_args = self._build_command_args(
            "image_data",
            {
                "image_data": bytes(data),
                "image_format": image_format,
                "name": name,
                "thumbnail": thumb_value,
                "replica_name": replica_name,
                "store": store,
                "verbose": self.args.verbose if verbose is None else int(verbose),
            },
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        add_image_data(cmd_args, self.cur, self.con)

    def publish_image(self, data: bytes, *, publication_id: str, title: str, variables=None, source_files=None) -> dict:
        """Atomically embed a PNG, its catalogue record, and optional associations.

        ``publication_id`` is an immutable UUID supplied by the caller. Reusing it
        returns the original publication, even if the caller supplies new values.
        ``variables`` and ``source_files`` use the same association specs as visualization_sequence.
        This operation adds no scientific provenance records.
        """
        if not self.connected:
            self.open(create=False)
        return publish_image(
            self,
            data,
            publication_id=publication_id,
            title=title,
            variables=variables,
            source_files=source_files,
        )

    def publish_video(
        self,
        data: bytes,
        *,
        preview: bytes,
        publication_id: str,
        title: str,
        video_metadata: dict,
        variables=None,
        source_files=None,
    ) -> dict:
        """Atomically embed an MP4, PNG poster, record, and optional associations.

        ``video_metadata`` supplies validated width, height, frame_count, fps and
        duration. Optional ``time_values``, ``time_unit`` and ``time_source``
        preserve the existing physical-time contract: one finite, non-decreasing
        time per encoded frame. Without a mapping, playback uses frame indices.
        Reusing the publication UUID returns the immutable original record.
        This operation adds no scientific provenance records.
        """
        if not self.connected:
            self.open(create=False)
        return publish_video(
            self,
            data,
            preview=preview,
            publication_id=publication_id,
            title=title,
            video_metadata=video_metadata,
            variables=variables,
            source_files=source_files,
        )

    def scalar_field_data(
        self,
        data,
        name: str | None = None,
        dtype: str | None = None,
        shape: list[int] | tuple[int, int] | None = None,
        metadata=None,
        layout: str = "row-major",
        compression: str = "none",
        encoding: str = "raw",
        replica_name: str | None = None,
        verbose: int | None = None,
    ):
        payload, scalar_metadata = self._coerce_scalar_field_input(
            data=data,
            dtype=dtype,
            shape=shape,
            metadata=metadata,
            layout=layout,
            compression=compression,
            encoding=encoding,
        )
        cmd_args = self._build_command_args(
            "scalar_field_data",
            {
                "scalar_field_data": payload,
                "scalar_field_metadata": scalar_metadata,
                "name": name,
                "replica_name": replica_name,
                "verbose": self.args.verbose if verbose is None else int(verbose),
            },
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        add_scalar_field_data(cmd_args, self.cur, self.con)

    def delete_uuid(self, uuid: str):
        if not self.connected:
            self.open(create=True, truncate=False)
        delete_dataset(self.args, self.cur, self.con, uniqueid=uuid)
        sql_commit(self.con)

    def delete_name(self, name: str):
        if not self.connected:
            self.open(create=True, truncate=False)
        delete_dataset(self.args, self.cur, self.con, name=name)
        sql_commit(self.con)

    def delete_replica(self, replicaid: int):
        if not self.connected:
            self.open(create=True, truncate=False)
        delete_replica(self.args, self.cur, self.con, replicaid, True)
        sql_commit(self.con)

    def delete_time_series(self, name: str):
        if not self.connected:
            self.open(create=True, truncate=False)
        delete_time_series(name, self.cur, self.con)

    def add_archival_storage(
        self,
        system: str,
        host: str,
        directory: str,
        tarfilename: str = "",
        tarfileidx: str = "",
        longhostname: str = "",
        note: str = "",
    ) -> tuple[int, int, int]:
        check_archival_storage_system_name(system)
        cmd_args = self._build_command_args(
            "archival_storage",
            {
                "system": system,
                "host": host,
                "directory": directory,
                "tarfilename": tarfilename,
                "tarfileidx": tarfileidx,
                "longhostname": longhostname,
                "note": note,
            },
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        host_id, dir_id, archive_id = add_archival_storage(cmd_args, self.cur, self.con)
        return host_id, dir_id, archive_id

    def add_image_tar(
        self,
        tar_path: str | Path,
        *,
        system: str,
        host: str,
        directory: str,
        sequences: Sequence[ImageTarSequence],
        longhostname: str = "",
        note: str = "",
    ) -> list[str]:
        """Register image members from a TAR as archived datasets and sequences.

        Each sequence mapping accepts the same fields as ``visualization_sequence``
        and its ``items`` must be ordered TAR member paths.
        """
        tar_file = Path(tar_path).expanduser().resolve()
        if not tar_file.is_file():
            raise FileNotFoundError(f"TAR file not found: {tar_file}")
        if not sequences:
            raise ValueError("add_image_tar requires at least one sequence")

        normalized_sequences: list[ImageTarSequence] = []
        requested_images: set[str] = set()
        for sequence in sequences:
            if not isinstance(sequence, Mapping):
                raise ValueError("Each image TAR sequence must be a mapping")
            normalized_sequence, image_names = self._normalize_image_tar_sequence(sequence)
            normalized_sequences.append(normalized_sequence)
            requested_images.update(image_names)

        storage = self._build_command_args(
            "archival_storage",
            {
                "system": system,
                "host": host,
                "directory": directory,
                "tarfilename": tar_file.name,
                "tarfileidx": "",
                "longhostname": longhostname,
                "note": note,
            },
        )
        check_archival_storage_system_name(system)
        if not self.connected:
            self.open(create=True, truncate=False)
        with self.con:
            host_id, dir_id, archive_id = add_archival_storage(storage, self.cur, self.con, commit=False)
            registered = register_tar_images(
                tar_file,
                archive_id,
                host_id,
                dir_id,
                requested_images,
                self.cur,
                self.con,
                commit=False,
            )

            for sequence in normalized_sequences:
                sequence_args = self._build_command_args(
                    "visualization_sequence",
                    {
                        "name": sequence["name"],
                        "vis_type": sequence["vis_type"],
                        "variables": sequence["variables"],
                        "items": sequence["items"],
                        "source_dataset": sequence.get("source_dataset"),
                        "source_files": sequence.get("source_files"),
                        "thumbnail_name": sequence.get("thumbnail_name"),
                        "thumbnail_uuid": sequence.get("thumbnail_uuid"),
                        "metadata": sequence.get("metadata"),
                        "replace": sequence.get("replace", False),
                    },
                )
                add_visualization_sequence(sequence_args, self.cur, self.con, commit=False)
        return registered

    @staticmethod
    def _optional_sequence_string(sequence: Mapping[str, object], key: str) -> str | None:
        value = sequence.get(key)
        if value is not None and not isinstance(value, str):
            raise ValueError(f"Sequence field {key!r} must be a string")
        return value

    @staticmethod
    def _normalize_image_tar_sequence(
        sequence: Mapping[str, object],
    ) -> tuple[ImageTarSequence, set[str]]:
        name = sequence.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Each sequence requires a non-empty string name")
        vis_type = sequence.get("vis_type")
        if not isinstance(vis_type, str) or not vis_type.strip():
            raise ValueError(f"Sequence {name!r} requires a non-empty string vis_type")
        variables = sequence.get("variables", []) or []
        if not isinstance(variables, Sequence) or isinstance(variables, (str, bytes)):
            raise ValueError(f"Sequence {name!r} variables must be a list")
        items = sequence.get("items")
        if not isinstance(items, Sequence) or isinstance(items, (str, bytes)) or not items:
            raise ValueError(f"Sequence {name!r} requires a non-empty ordered items list")

        normalized_items: list[Mapping[str, object]] = []
        image_names: set[str] = set()
        for item in items:
            normalized_item, member_name = Manager._normalize_image_tar_item(item)
            normalized_items.append(normalized_item)
            image_names.add(member_name)

        normalized_sequence: ImageTarSequence = {
            "name": name,
            "vis_type": vis_type,
            "variables": variables,
            "items": normalized_items,
        }
        source_files = sequence.get("source_files", [])
        if source_files is None:
            source_files = []
        if not isinstance(source_files, Sequence) or isinstance(source_files, (str, bytes)):
            raise ValueError(f"Sequence {name!r} source_files must be a list")
        normalized_sequence["source_files"] = source_files
        for key in ("source_dataset", "thumbnail_name", "thumbnail_uuid"):
            value = Manager._optional_sequence_string(sequence, key)
            if value is not None:
                normalized_sequence[key] = value
        metadata = sequence.get("metadata")
        if metadata is not None:
            normalized_sequence["metadata"] = metadata
        replace = sequence.get("replace", False)
        if not isinstance(replace, bool):
            raise ValueError(f"Sequence {name!r} field 'replace' must be a boolean")
        normalized_sequence["replace"] = replace
        return normalized_sequence, image_names

    @staticmethod
    def _normalize_image_tar_item(item: str | Mapping[str, object]) -> tuple[Mapping[str, object], str]:
        if isinstance(item, Mapping):
            item_type = item.get("type", "IMAGE")
            if not isinstance(item_type, str) or item_type.upper() != "IMAGE":
                raise ValueError("TAR image sequences can only contain IMAGE items")
            member_name = item.get("name")
            if not isinstance(member_name, str) or not member_name:
                raise ValueError("TAR sequence item mappings require a non-empty string name")
            normalized_item = dict(item)
            normalized_item["type"] = "IMAGE"
            normalized_item["name"] = member_name
            return normalized_item, member_name
        if not isinstance(item, str) or not item:
            raise ValueError("TAR sequence items must be non-empty member path strings")
        return {"type": "IMAGE", "name": item}, item

    def archived_replica(
        self, name: str, dirid: int, archiveid: int = 0, newpath: str = "", replica: int = 0, move: bool = False
    ):
        cmd_args = self._build_command_args(
            "archived_replica",
            {
                "name": name,
                "dirid": dirid,
                "archiveid": archiveid,
                "newpath": newpath,
                "replica": replica,
                "move": move,
            },
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        archive_dataset(cmd_args, self.cur, self.con)

    def add_time_series(self, name: str, datasets: str | list[str], replace: bool = False):
        dslist = datasets
        if isinstance(datasets, str):
            dslist = [datasets]
        cmd_args = self._build_command_args(
            "add_time_series",
            {"name": name, "datasets": dslist, "replace": replace},
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        add_time_series(cmd_args, self.cur, self.con)

    def visualization_sequence(
        self,
        name: str,
        vis_type: str,
        variables=None,
        items=None,
        source_dataset: str | None = None,
        thumbnail_name: str | None = None,
        thumbnail_uuid: str | None = None,
        metadata=None,
        replace: bool = False,
        source_files=None,
    ) -> int:
        """Register an ordered visualization sequence.

        ``variables`` is optional. ``source_files`` may contain dataset names
        or mappings with ``dataset`` (or ``name``) and an optional ``role``;
        the default role is ``source``. File associations are independent of
        variable associations, and both may be omitted.
        """
        cmd_args = self._build_command_args(
            "visualization_sequence",
            {
                "name": name,
                "vis_type": vis_type,
                "variables": variables,
                "items": items,
                "source_dataset": source_dataset,
                "source_files": source_files,
                "thumbnail_name": thumbnail_name,
                "thumbnail_uuid": thumbnail_uuid,
                "metadata": metadata,
                "replace": replace,
            },
        )
        if not self.connected:
            self.open(create=True, truncate=False)
        return add_visualization_sequence(cmd_args, self.cur, self.con)

    def visualization(
        self,
        images,
        vis_type: str | None = None,
        variables=None,
        source_dataset: str | None = None,
        name: str | None = None,
        sequence_name: str | None = None,
        image_names: str | list[str] | None = None,
        steps: list[int] | tuple[int, ...] | None = None,
        image_format: str | None = None,
        thumbnail: list[int] | tuple[int, int] | None = None,
        thumbnail_image: int = 0,
        store: bool = False,
        metadata=None,
        replace: bool = False,
        kind: str | None = None,
        variable: str | None = None,
        color_by: str | None = None,
        contour_by: str | None = None,
        streamline_by=None,
        x_axis: str | None = None,
        y_axis=None,
        verbose: int | None = None,
        source_files=None,
    ) -> int:
        """Add images and register them as a visualization sequence.

        Variable associations and ``source_files`` are optional. Each source
        file may be a dataset name or a mapping with ``dataset`` (or ``name``)
        and an optional ``role`` (default ``source``). When no variable source
        is available to infer a sequence name, pass ``name`` or
        ``sequence_name`` explicitly.
        """
        image_inputs = self._normalize_visualization_images(images)
        if not image_inputs:
            raise ValueError("visualization requires at least one image")

        resolved_vis_type = self._resolve_visualization_kind(kind, vis_type)
        variable_specs = self._build_visualization_variable_specs(
            variables=variables,
            variable=variable,
            color_by=color_by,
            contour_by=contour_by,
            streamline_by=streamline_by,
            x_axis=x_axis,
            y_axis=y_axis,
            source_dataset=source_dataset,
        )
        sequence_name = self._resolve_visualization_sequence_name(
            source_dataset=source_dataset,
            name=name,
            sequence_name=sequence_name,
            variables=variable_specs,
        )
        logical_image_names = self._resolve_visualization_image_names(
            image_inputs=image_inputs,
            sequence_name=sequence_name,
            image_names=image_names,
            steps=steps,
            image_format=image_format,
        )

        if not 0 <= int(thumbnail_image) < len(image_inputs):
            raise ValueError("thumbnail_image index is out of range")

        image_verbose = int(self.args.verbose if verbose is None else verbose)
        for idx, image_input in enumerate(image_inputs):
            logical_name = logical_image_names[idx]
            if self._is_path_like_image(image_input):
                self.image(
                    str(image_input),
                    name=logical_name,
                    store=store,
                    thumbnail=thumbnail,
                    verbose=image_verbose,
                )
            else:
                image_bytes, resolved_format = self._coerce_image_input(image_input, image_format)
                self.image_data(
                    image_bytes,
                    resolved_format,
                    name=logical_name,
                    thumbnail=thumbnail,
                    replica_name=f"generated/{Path(logical_name).name}",
                    store=store,
                    verbose=image_verbose,
                )

        return self.visualization_sequence(
            name=sequence_name,
            vis_type=resolved_vis_type,
            variables=variable_specs,
            items=[{"type": "IMAGE", "name": logical_name} for logical_name in logical_image_names],
            source_dataset=source_dataset,
            source_files=source_files,
            thumbnail_name=logical_image_names[int(thumbnail_image)],
            metadata=metadata,
            replace=replace,
        )

    def merge(self, source: str | Path, *, apply: bool = False) -> MergeResult:
        """Preview a fork merge, or apply it atomically when conflict-free."""
        if not self.connected:
            self.open(create=False)
        return merge_archive(self.con, source, apply=apply)

    def upgrade(self) -> str:
        if not self.connected:
            self.open(create=True, truncate=False)
        new_version = upgrade_aca(self.args, self.cur, self.con)
        return new_version

    def campaign_uuid(self) -> UUID:
        """Return the stable public identity stored inside this ACA."""

        if not self.connected:
            self.open(create=False, truncate=False)
        return ProvStore(self.con).campaign_uuid()

    def add_prov_document(
        self,
        document: ProvDocument,
        *,
        name: str,
        activate: bool = False,
    ) -> UUID:
        """Store a canonical PROV-JSON document and return its stable UUID."""

        if not self.connected:
            self.open(create=True, truncate=False)
        info = ProvStore(self.con).add_document(document, name=name, active=activate)
        return info.document_id

    def prov_documents(self, *, active: bool | None = None) -> list[ProvDocumentInfo]:
        """List stored provenance documents without loading their content."""

        if not self.connected:
            self.open(create=False, truncate=False)
        return ProvStore(self.con).documents(active=active)

    def prov_document(self, document_id: UUID | str) -> ProvDocument:
        """Load and verify one stored provenance document by UUID or name."""

        if not self.connected:
            self.open(create=False, truncate=False)
        return ProvStore(self.con).document(document_id)

    def set_prov_document_active(
        self,
        document_id: UUID | str,
        *,
        active: bool = True,
    ) -> ProvDocumentInfo:
        """Promote an imported PROV document into or out of the active graph."""

        if not self.connected:
            self.open(create=False, truncate=False)
        return ProvStore(self.con).set_document_active(document_id, active=active)

    def export_prov(self, document_id: UUID | str, path: str | Path) -> None:
        """Export the exact canonical PROV-JSON stored in the campaign."""

        if not self.connected:
            self.open(create=False, truncate=False)
        ProvStore(self.con).export_document(document_id, path)

    def add_agent(
        self,
        kind: str,
        name: str | None = None,
        *,
        version: str | None = None,
        agent_id: UUID | None = None,
    ) -> QualifiedName:
        """Add a responsible person, software package, organization, or instrument."""

        if not self.connected:
            self.open(create=True, truncate=False)
        return CampaignProvenance(self.con).add_agent(
            kind,
            name,
            version=version,
            agent_id=agent_id,
        )

    def add_plan(
        self,
        name: str,
        *,
        location: str | None = None,
        value: str | None = None,
        plan_id: UUID | None = None,
    ) -> QualifiedName:
        """Add a workflow, configuration, script, or other PROV Plan."""

        if not self.connected:
            self.open(create=True, truncate=False)
        return CampaignProvenance(self.con).add_plan(
            name,
            location=location,
            value=value,
            plan_id=plan_id,
        )

    def add_dataset_entity(self, name: str) -> QualifiedName:
        """Register a typed dataset Entity; unchanged registration performs no write."""

        if not self.connected:
            self.open(create=True, truncate=False)
        return CampaignProvenance(self.con).add_dataset_entity(name)

    def dataset_entity(self, name: str) -> QualifiedName:
        """Look up an active dataset Entity; raise if it has not been registered."""

        if not self.connected:
            self.open(create=False, truncate=False)
        return CampaignProvenance(self.con).dataset_entity(name)

    def add_visualization_sequence_entity(self, name: str) -> QualifiedName:
        """Register the current sequence snapshot; unchanged membership performs no write."""

        if not self.connected:
            self.open(create=True, truncate=False)
        return CampaignProvenance(self.con).add_visualization_sequence_entity(name)

    def visualization_sequence_entity(self, name: str) -> QualifiedName:
        """Look up the current registered snapshot; raise if none matches membership."""

        if not self.connected:
            self.open(create=False, truncate=False)
        return CampaignProvenance(self.con).visualization_sequence_entity(name)

    def add_variable(
        self,
        *,
        dataset: str,
        variable: str,
        definition: str,
        variable_id: UUID | None = None,
        units: str | None = None,
        coordinate_system: str | None = None,
    ) -> QualifiedName:
        """Create one stable logical variable backed by an existing ACA dataset."""

        if not self.connected:
            self.open(create=True, truncate=False)
        return CampaignProvenance(self.con).add_variable(
            dataset=dataset,
            variable=variable,
            definition=definition,
            variable_id=variable_id,
            units=units,
            coordinate_system=coordinate_system,
        )

    def add_activity(
        self,
        action: str,
        *,
        inputs: Mapping[str, QualifiedName] | None = None,
        outputs: Mapping[str, QualifiedName],
        name: str | None = None,
        derivations: Mapping[str, Sequence[str]] | None = None,
        context: Mapping[str, QualifiedName] | None = None,
        metadata: Mapping[str, object] | None = None,
        agent: QualifiedName | None = None,
        plan: QualifiedName | None = None,
        activity_id: UUID | None = None,
    ) -> ActivityResult:
        """Add an Activity with causal product inputs and existing product outputs."""

        if not self.connected:
            self.open(create=True, truncate=False)
        return CampaignProvenance(self.con).add_activity(
            action,
            inputs=inputs,
            outputs=outputs,
            name=name,
            derivations=derivations,
            context=context,
            metadata=metadata,
            agent=agent,
            plan=plan,
            activity_id=activity_id,
        )

    def normalize_files(self, files: list[str | Path] | str | Path) -> list[str]:
        if isinstance(files, (str, Path)):
            return [str(files)]
        return [str(entry) for entry in files]

    def _normalize_visualization_images(self, images):
        if isinstance(images, (str, Path, bytes, bytearray, memoryview, PILImage.Image)):
            return [images]
        if self._is_matplotlib_figure(images):
            return [images]
        return list(images)

    def _is_path_like_image(self, image) -> bool:
        return isinstance(image, (str, Path))

    def _is_matplotlib_figure(self, image) -> bool:
        image_type = type(image)
        return image_type.__module__.startswith("matplotlib.") and hasattr(image, "savefig")

    def _infer_image_format(self, data: bytes) -> str | None:
        if data.startswith(b"\x89PNG\r\n\x1a\n"):
            return "PNG"
        if data.startswith(b"\xff\xd8\xff"):
            return "JPEG"
        if data.startswith(b"GIF87a") or data.startswith(b"GIF89a"):
            return "GIF"
        return None

    def _coerce_image_input(self, image, image_format: str | None) -> tuple[bytes, str]:
        if isinstance(image, memoryview):
            image = image.tobytes()
        if isinstance(image, bytearray):
            image = bytes(image)
        if isinstance(image, bytes):
            resolved_format = image_format or self._infer_image_format(image)
            if not resolved_format:
                raise ValueError("image_format is required for unrecognized in-memory image bytes")
            return image, resolved_format
        if isinstance(image, PILImage.Image):
            if not image_format:
                image_format = "PNG"
            buf = BytesIO()
            image.save(buf, format=image_format.upper())
            return buf.getvalue(), image_format
        if self._is_matplotlib_figure(image):
            resolved_format = image_format or "PNG"
            buf = BytesIO()
            image.savefig(buf, format=resolved_format.lower())
            return buf.getvalue(), resolved_format
        raise TypeError(f"Unsupported visualization image input type: {type(image)!r}")

    def _validate_scalar_field_storage_options(self, layout: str, compression: str, encoding: str):
        layout_value = str(layout or "").strip().lower()
        if layout_value != "row-major":
            raise ValueError("Only row-major scalar field layout is supported currently")

        compression_value = str(compression or "").strip().lower()
        if compression_value != "none":
            raise ValueError("Only compression='none' is supported for scalar fields currently")

        encoding_value = str(encoding or "").strip().lower()
        if encoding_value != "raw":
            raise ValueError("Only encoding='raw' is supported for scalar fields currently")

    def _normalize_scalar_field_shape(self, shape: list[int] | tuple[int, int] | None) -> tuple[int, ...]:
        shape_tuple = tuple(int(dim) for dim in shape) if shape is not None else ()
        if shape_tuple and len(shape_tuple) != 2:
            raise ValueError("shape=[height, width] must contain exactly two dimensions")
        return shape_tuple

    def _normalize_scalar_field_input_data(self, data):
        if isinstance(data, memoryview):
            return data.tobytes()
        if isinstance(data, bytearray):
            return bytes(data)
        return data

    def _scalar_field_storage_dtype(self, dtype) -> np.dtype:
        storage_dtype = np.dtype(dtype).newbyteorder("<")
        if storage_dtype.kind not in {"f", "u", "i"}:
            raise ValueError(f"Unsupported scalar field dtype: {storage_dtype.name}")
        return storage_dtype

    def _coerce_scalar_field_bytes(
        self,
        data: bytes,
        dtype: str | None,
        shape_tuple: tuple[int, ...],
    ) -> tuple[bytes, np.ndarray, np.dtype]:
        if dtype is None:
            raise ValueError("dtype is required when scalar field data is bytes")
        if len(shape_tuple) != 2:
            raise ValueError("shape=[height, width] is required when scalar field data is bytes")

        storage_dtype = self._scalar_field_storage_dtype(dtype)
        expected = math.prod(shape_tuple) * storage_dtype.itemsize
        if len(data) != expected:
            raise ValueError(f"Scalar field byte payload has {len(data)} bytes; expected {expected}")

        arr = np.frombuffer(data, dtype=storage_dtype).reshape(shape_tuple)
        return data, arr, storage_dtype

    def _coerce_scalar_field_array(
        self,
        data,
        dtype: str | None,
        shape_tuple: tuple[int, ...],
    ) -> tuple[bytes, np.ndarray, np.dtype, tuple[int, ...]]:
        arr = np.asarray(data)
        if arr.ndim != 2:
            raise ValueError("scalar_field_data requires a rank-2 array or explicit shape=[height, width]")
        if len(shape_tuple) == 2 and shape_tuple != tuple(int(dim) for dim in arr.shape):
            raise ValueError(f"shape={list(shape_tuple)} does not match scalar field array shape={list(arr.shape)}")

        array_shape = tuple(int(dim) for dim in arr.shape)
        storage_dtype = self._scalar_field_storage_dtype(dtype if dtype is not None else arr.dtype)
        arr = np.ascontiguousarray(arr.astype(storage_dtype, copy=False))
        return arr.tobytes(order="C"), arr, storage_dtype, array_shape

    def _build_scalar_field_metadata(
        self,
        metadata,
        shape_tuple: tuple[int, ...],
        storage_dtype: np.dtype,
        arr: np.ndarray,
    ) -> dict:
        if shape_tuple[0] <= 0 or shape_tuple[1] <= 0:
            raise ValueError("Scalar field shape must be [height, width] with positive dimensions")

        scalar_metadata = dict(metadata or {})
        value_encoding = str(scalar_metadata.get("value_encoding", "direct") or "direct").strip().lower()
        if value_encoding != "direct":
            raise ValueError("Only value_encoding='direct' is supported for scalar fields currently")
        scalar_metadata.update(
            {
                "format_version": 1,
                "kind": "scalarField",
                "rank": 2,
                "shape": [int(shape_tuple[0]), int(shape_tuple[1])],
                "dtype": storage_dtype.name,
                "byte_order": "little",
                "layout": "row-major",
                "encoding": "raw",
                "compression": "none",
                "value_encoding": "direct",
            }
        )

        if "min" not in scalar_metadata or "max" not in scalar_metadata:
            if storage_dtype.kind == "f":
                finite = arr[np.isfinite(arr)]
            else:
                finite = arr.reshape(-1)
            if finite.size:
                scalar_metadata.setdefault("min", float(np.min(finite)))
                scalar_metadata.setdefault("max", float(np.max(finite)))

        return scalar_metadata

    def _coerce_scalar_field_input(
        self,
        data,
        dtype: str | None,
        shape: list[int] | tuple[int, int] | None,
        metadata,
        layout: str,
        compression: str,
        encoding: str,
    ) -> tuple[bytes, dict]:
        self._validate_scalar_field_storage_options(layout, compression, encoding)
        shape_tuple = self._normalize_scalar_field_shape(shape)
        data = self._normalize_scalar_field_input_data(data)

        if isinstance(data, bytes):
            payload, arr, storage_dtype = self._coerce_scalar_field_bytes(data, dtype, shape_tuple)
        else:
            payload, arr, storage_dtype, shape_tuple = self._coerce_scalar_field_array(data, dtype, shape_tuple)

        if len(shape_tuple) != 2:
            raise ValueError("Scalar field shape must be [height, width] with positive dimensions")

        scalar_metadata = self._build_scalar_field_metadata(metadata, shape_tuple, storage_dtype, arr)
        return payload, scalar_metadata

    def _normalize_visualization_variable_specs(self, variables, source_dataset: str | None):
        if variables is None:
            return []
        if isinstance(variables, (str, dict, tuple)):
            variable_list = [variables]
        else:
            variable_list = list(variables)
        normalized = []
        default_source_dataset = source_dataset or ""
        for entry in variable_list:
            if isinstance(entry, str):
                normalized.append({"name": entry, "role": "primary", "source_dataset": default_source_dataset})
                continue
            if isinstance(entry, dict):
                item = dict(entry)
                if "source_dataset" not in item or not item.get("source_dataset"):
                    item["source_dataset"] = default_source_dataset
                if ("role" not in item or not item.get("role")) and item.get("use"):
                    item["role"] = item["use"]
                if "role" not in item or not item.get("role"):
                    item["role"] = "primary"
                normalized.append(item)
                continue
            if isinstance(entry, tuple):
                if len(entry) == 0:
                    continue
                item = {"name": entry[0], "role": "primary", "source_dataset": default_source_dataset}
                if len(entry) >= 2 and entry[1]:
                    item["role"] = entry[1]
                if len(entry) >= 3 and entry[2]:
                    item["source_dataset"] = entry[2]
                normalized.append(item)
                continue
            raise TypeError(f"Unsupported variable specification: {entry!r}")
        for item in normalized:
            if not item.get("source_dataset"):
                raise ValueError(f"Variable {item.get('name')!r} requires source_dataset")
        return normalized

    def _resolve_visualization_kind(self, kind: str | None, vis_type: str | None) -> str:
        if kind and vis_type and kind != vis_type:
            raise ValueError("visualization received both kind and vis_type with different values")
        return str(kind or vis_type or "visualization")

    def _semantic_variable_specs(
        self,
        variable: str | None,
        color_by: str | None,
        contour_by: str | None,
        streamline_by,
        x_axis: str | None,
        y_axis,
    ) -> list[dict[str, str]]:
        specs: list[dict[str, str]] = []
        if variable:
            specs.append({"name": str(variable), "role": "primary"})
        if color_by:
            specs.append({"name": str(color_by), "role": "color-by"})
        if contour_by:
            specs.append({"name": str(contour_by), "role": "contour-by"})
        if streamline_by:
            if isinstance(streamline_by, (str, Path)):
                specs.append({"name": str(streamline_by), "role": "streamline-by"})
            else:
                names = [str(entry) for entry in streamline_by]
                if len(names) == 2:
                    specs.append({"name": names[0], "role": "streamline-x"})
                    specs.append({"name": names[1], "role": "streamline-y"})
                else:
                    for name in names:
                        specs.append({"name": name, "role": "streamline-by"})
        if x_axis:
            specs.append({"name": str(x_axis), "role": "x-axis"})
        if y_axis:
            if isinstance(y_axis, (str, Path)):
                y_names = [str(y_axis)]
            else:
                y_names = [str(entry) for entry in y_axis]
            for name in y_names:
                specs.append({"name": name, "role": "y-axis"})
        return specs

    def _build_visualization_variable_specs(
        self,
        variables,
        variable: str | None,
        color_by: str | None,
        contour_by: str | None,
        streamline_by,
        x_axis: str | None,
        y_axis,
        source_dataset: str | None,
    ):
        semantic_specs = self._semantic_variable_specs(variable, color_by, contour_by, streamline_by, x_axis, y_axis)
        if variables is not None and semantic_specs:
            raise ValueError("Use either variables=... or semantic arguments, not both")
        variable_inputs = variables if variables is not None else semantic_specs
        return self._normalize_visualization_variable_specs(variable_inputs, source_dataset)

    def _default_visualization_token(self, variables) -> str:
        if len(variables) == 1 and variables[0]["role"] == "primary":
            return str(variables[0]["name"])
        parts = [f"{entry['role']}-{entry['name']}" for entry in variables]
        return "__".join(parts)

    def _default_visualization_name(self, source_dataset: str | None, variables) -> str:
        root = source_dataset
        if not root and variables:
            root = variables[0]["source_dataset"]
        if not root:
            root = "visualization"
        return f"{root}/visualizations/{self._default_visualization_token(variables)}"

    def _resolve_visualization_sequence_name(
        self,
        source_dataset: str | None,
        name: str | None,
        sequence_name: str | None,
        variables,
    ) -> str:
        if name and sequence_name:
            raise ValueError("Use either name or sequence_name, not both")
        if sequence_name:
            return str(sequence_name)
        if not variables and not name:
            raise ValueError("A visualization without variables requires an explicit name or sequence_name")
        if not name:
            return self._default_visualization_name(source_dataset, variables)
        if "/" in str(name):
            return str(name)
        root = source_dataset or (variables[0]["source_dataset"] if variables else "") or "visualization"
        return f"{root}/visualizations/{name}"

    def _resolve_visualization_image_names(
        self,
        image_inputs,
        sequence_name: str,
        image_names,
        steps,
        image_format: str | None,
    ) -> list[str]:
        if image_names is not None:
            if isinstance(image_names, (str, Path)):
                names = [str(image_names)]
            else:
                names = [str(entry) for entry in image_names]
            if len(names) != len(image_inputs):
                raise ValueError("image_names length must match number of images")
            return names

        if steps is not None:
            step_values = [int(step) for step in steps]
            if len(step_values) != len(image_inputs):
                raise ValueError("steps length must match number of images")
        else:
            step_values = list(range(len(image_inputs)))

        generated: list[str] = []
        for step, image_input in zip(step_values, image_inputs, strict=True):
            suffix = self._guess_image_suffix(image_input, image_format)
            generated.append(f"{sequence_name}/image.{step:06d}{suffix}")
        return generated

    def _guess_image_suffix(self, image_input, image_format: str | None) -> str:
        if isinstance(image_input, Path):
            suffix = image_input.suffix
            if suffix:
                return suffix
        if isinstance(image_input, str):
            suffix = Path(image_input).suffix
            if suffix:
                return suffix
        if image_format:
            return "." + image_format.lower().lstrip(".")
        if isinstance(image_input, (bytes, bytearray, memoryview)):
            data = bytes(image_input)
            inferred = self._infer_image_format(data)
            if inferred == "JPEG":
                return ".jpg"
            if inferred:
                return "." + inferred.lower()
        return ".png"


def _load_json_object(path: str, label: str) -> dict:
    with open(path, encoding="utf-8") as json_file:
        data = json.load(json_file)
    if not isinstance(data, dict):
        raise ValueError(f"{label} must contain a JSON object")
    return data


def _load_scalar_field_cli_input(args: argparse.Namespace) -> tuple[bytes | np.ndarray, dict]:
    input_path = Path(args.file)
    metadata = _load_json_object(args.metadata_json, "scalar field metadata") if args.metadata_json else {}
    if args.value_encoding is not None:
        metadata["value_encoding"] = args.value_encoding

    if input_path.suffix.lower() == ".npy":
        return np.load(input_path, allow_pickle=False), metadata
    return input_path.read_bytes(), metadata


def _require_manifest_fields(manifest: dict, required_fields: tuple[str, ...]) -> None:
    missing = [field for field in required_fields if field not in manifest]
    if missing:
        raise ValueError(f"visualization sequence manifest is missing required field(s): {', '.join(missing)}")


# pylint:disable = too-many-statements
def main(args=None, prog=None):
    parser = ArgParser(args=args, prog=prog)
    manager = Manager(
        archive=parser.args.archive,
        hostname=parser.args.hostname,
        campaign_store=parser.args.campaign_store,
        keyfile=parser.args.keyfile,
        verbose=parser.args.verbose,
        no_history=parser.args.no_history,
    )

    n_cmd = 0
    while parser.parse_next_command():
        print("=" * 10, f"  {parser.args.command}  ", "=" * 50)
        # print(parser.args)
        # print("--------------------------")
        n_cmd += 1
        create_allowed = True
        if parser.args.command in (
            "info",
            "visualization-sequence",
            "add-archival-storage",
            "archived-replica",
            "time-series",
            "upgrade",
            "vacuum",
            "remove-history",
        ):
            create_allowed = False
        if n_cmd == 1:
            try:
                manager.open(create=create_allowed, truncate=parser.args.truncate)
            except FileNotFoundError as e:
                print(f"ERROR: {e}")
                sys.exit(1)

        if parser.args.command == "info":
            info_data = manager.info(
                parser.args.list_replicas, parser.args.list_files, parser.args.show_deleted, parser.args.show_checksum
            )
            if parser.args.images:
                print_image_associations(info_data)
            else:
                print_info(info_data)
        elif parser.args.command == "remove-history":
            if not manager.history_enabled:
                print("History is already disabled (publication mode; merging unavailable).")
            else:
                print(
                    "WARNING: This permanently deletes all change history and entity identities.\n"
                    "The archive remains readable and editable as ACA 0.8, but it and its copies\n"
                    "can no longer participate in merges. This cannot be undone."
                )
                try:
                    confirmation = input("Remove history and permanently disable merging? [y/N] ")
                except (EOFError, KeyboardInterrupt):
                    confirmation = ""
                if confirmation.strip().lower() in {"y", "yes"}:
                    manager.remove_history(confirm=True)
                    print("History removed; publication mode enabled and archive compacted.")
                else:
                    print("Cancelled; history preserved.")
        elif parser.args.command == "vacuum":
            manager.vacuum()
        elif parser.args.command == "data":
            manager.data(parser.args.files, parser.args.name)
        elif parser.args.command == "text":
            manager.text(parser.args.files, parser.args.name, parser.args.store)
        elif parser.args.command == "schema":
            manager.set_schema(parser.args.schema_file)
        elif parser.args.command == "tar":
            manager.tar(
                parser.args.file,
                parser.args.index,
                include_patterns=parser.args.include_patterns,
                exclude_patterns=parser.args.exclude_patterns,
                host=parser.args.host,
                directory=parser.args.directory,
                protocol=parser.args.protocol,
                vacuum=not parser.args.no_vacuum,
            )
        elif parser.args.command == "image":
            manager.image(parser.args.file, parser.args.name, parser.args.store, parser.args.thumbnail)
        elif parser.args.command == "scalar-field":
            scalar_data, scalar_metadata = _load_scalar_field_cli_input(parser.args)
            manager.scalar_field_data(
                scalar_data,
                name=parser.args.name,
                dtype=parser.args.dtype,
                shape=parser.args.shape,
                metadata=scalar_metadata,
                layout=parser.args.layout,
                compression=parser.args.compression,
                encoding=parser.args.encoding,
                replica_name=parser.args.replica_name,
            )
        elif parser.args.command == "visualization-sequence":
            manifest = _load_json_object(parser.args.manifest, "visualization sequence manifest")
            _require_manifest_fields(manifest, ("name", "vis_type", "items"))
            manager.visualization_sequence(
                name=manifest["name"],
                vis_type=manifest["vis_type"],
                variables=manifest.get("variables", []),
                items=manifest["items"],
                source_dataset=manifest.get("source_dataset"),
                source_files=manifest.get("source_files", []),
                thumbnail_name=manifest.get("thumbnail_name"),
                thumbnail_uuid=manifest.get("thumbnail_uuid"),
                metadata=manifest.get("metadata"),
                replace=bool(manifest.get("replace", False) or parser.args.replace),
            )
        elif parser.args.command == "video":
            manifest = _load_json_object(parser.args.manifest, "video manifest")
            _require_manifest_fields(manifest, ("file_path", "name", "variables", "vis_type"))
            video_options = dict(manifest)
            video_options["replace"] = bool(video_options.get("replace", False) or parser.args.replace)
            manager.video(**video_options)
        elif parser.args.command == "delete":
            if parser.args.uuid is not None:
                for uid in parser.args.uuid:
                    manager.delete_uuid(uid)
            if parser.args.name is not None:
                for name in parser.args.name:
                    manager.delete_name(name)
            if parser.args.replica is not None:
                for rep in parser.args.replica:
                    manager.delete_replica(int(rep))
        elif parser.args.command == "add-archival-storage":
            host_id, dir_id, archive_id = manager.add_archival_storage(
                parser.args.system,
                parser.args.host,
                parser.args.directory,
                parser.args.tarfilename,
                parser.args.tarfileidx,
                parser.args.longhostname,
                parser.args.note,
            )
            if archive_id > 0:
                print(f"Archive storage added: host id = {host_id}, directory id = {dir_id} archive id = {archive_id}")
            else:
                print("Adding archive storage FAILED")
        elif parser.args.command == "archived-replica":
            manager.archived_replica(
                parser.args.name, parser.args.dirid, parser.args.archiveid, parser.args.newpath, parser.args.replica
            )
        elif parser.args.command == "time-series":
            if parser.args.remove:
                manager.delete_time_series(parser.args.name)
            manager.add_time_series(parser.args.name, parser.args.dataset, parser.args.replace)
        elif parser.args.command == "upgrade":
            manager.upgrade()
        else:
            print(f"This should not happen. Unknown command accepted by argparser: {parser.args.command}")

    if len(sql_error_list) > 0:
        print()
        print("!!!! SQL Errors encountered")
        for serr in sql_error_list:
            print(f"  {serr.sqlite_errorcode}  {serr.sqlite_errorname}: {serr}")
        print("!!!!")
        print()


if __name__ == "__main__":
    main()
