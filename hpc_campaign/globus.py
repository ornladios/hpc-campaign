"""Resolve Globus collection HTTPS endpoints and prepare credentials for ADIOS2."""

import argparse
import fcntl
import json
import os
import re
import stat
import tempfile
from importlib import import_module
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

import yaml

DEFAULT_CLIENT_ID = "a7a122f4-2645-4716-b018-5fb3d1cc0ae6"


class GlobusLoginError(RuntimeError):
    """A Globus SDK failure that can be reported without exposing the response body."""


def https_origin(value: str) -> str:
    address = urlsplit(value)
    if address.scheme != "https" or not address.hostname:
        raise ValueError("The collection must advertise an HTTPS origin")
    if address.username is not None or address.path not in ("", "/") or address.query or address.fragment:
        raise ValueError("The collection must advertise an HTTPS origin")
    origin = f"https://{address.netloc}"
    if not re.fullmatch(r"https://[a-zA-Z0-9.-]+(:[0-9]{1,5})?", origin):
        raise ValueError("Invalid collection HTTPS origin")
    if address.port == 0:
        raise ValueError("Invalid collection HTTPS port")
    return origin


def runtime_directory() -> Path:
    directory = os.environ.get("ADIOS2_GLOBUS_RUNTIME_DIR")
    return Path(directory) if directory else Path.home() / ".config/hpc-campaign/globus"


def _check_private_directory(directory: Path) -> None:
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError(f"Globus credential directory must be owner-only: {directory}")


def _atomic_write(destination: Path, contents: str, permissions: int) -> None:
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=destination.parent, delete=False) as file:
        staged = Path(file.name)
        try:
            file.write(contents)
            file.close()
            staged.chmod(permissions)
            staged.replace(destination)
        finally:
            staged.unlink(missing_ok=True)


def write_runtime_record(collection: str, origin: str, token) -> Path:
    directory = runtime_directory()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    _check_private_directory(directory)

    destination = directory / f"{UUID(collection)}.json"
    record = {
        "origin": https_origin(origin),
        "access_token": token.access_token,
        "expires_at": token.expires_at_seconds,
    }
    _atomic_write(destination, json.dumps(record), 0o600)
    return destination


def _configure_https_host(path: Path, collection: str, origin: str) -> None:
    try:
        text = path.read_text(encoding="utf-8")
        permissions = stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        text, permissions = "", 0o600

    try:
        hosts = yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise ValueError(f"Invalid YAML in {path}") from error
    if hosts is not None and not isinstance(hosts, dict):
        raise ValueError(f"Expected a host mapping in {path}")
    hosts = hosts or {}
    if collection in hosts:
        entry = hosts[collection]
        seen = {collection}
        while isinstance(entry, str) and entry not in seen:
            seen.add(entry)
            entry = hosts.get(entry)
        if isinstance(entry, dict):
            for option in entry.values():
                if isinstance(option, dict) and str(option.get("protocol")).lower() == "https":
                    endpoint = option.get("endpoint")
                    if isinstance(endpoint, str) and https_origin(endpoint) == origin:
                        return
                    break
        raise ValueError(f"Update the HTTPS endpoint for {collection} in {path} to {origin}")

    entry = {collection: {"globus-https": {"protocol": "https", "endpoint": origin}}}
    _atomic_write(path, _append_host_entry(text, hosts, entry), permissions)


def _append_host_entry(text: str, hosts: dict, entry: dict) -> str:
    document = yaml.compose(text)
    if isinstance(document, yaml.MappingNode) and document.flow_style:
        # Replace only the flow mapping, preserving any surrounding comments.
        first, last = document.start_mark.index, document.end_mark.index
        return (
            text[:first]
            + yaml.safe_dump({**hosts, **entry}, default_flow_style=True, sort_keys=False).rstrip()
            + text[last:]
        )
    if isinstance(document, yaml.ScalarNode):
        first, last = document.start_mark.index, document.end_mark.index
        prefix = text[:first]
        separator = "\n" if prefix and not prefix.endswith("\n") else ""
        return prefix + separator + yaml.safe_dump(entry, sort_keys=False) + text[last:]

    # Insert before an optional explicit YAML document end.
    boundary = document.end_mark.index if document is not None else len(text)
    prefix = text[:boundary]
    separator = "\n" if prefix and prefix.endswith("\n") else "\n\n" if prefix else ""
    return prefix + separator + yaml.safe_dump(entry, sort_keys=False) + text[boundary:]


def prepare_collection(collection: str, origin: str, token=None) -> Path:
    collection = str(UUID(collection))
    origin = https_origin(origin)
    hosts_path = (Path.home() / ".config/hpc-campaign/hosts.yaml").resolve()
    hosts_path.parent.mkdir(parents=True, exist_ok=True)
    directory = os.open(hosts_path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        _configure_https_host(hosts_path, collection, origin)
        if token is not None:
            write_runtime_record(collection, origin, token)
        else:
            credential = runtime_directory() / f"{collection}.json"
            if credential.exists() or credential.is_symlink():
                _check_private_directory(credential.parent)
                credential.unlink(missing_ok=True)
    finally:
        os.close(directory)
    return hosts_path


def login(
    collection: str, client_id: str | None = None, anonymous: bool = False, *, endpoint: str | None = None
) -> Path:
    collection = str(UUID(collection))
    origin = https_origin(endpoint) if endpoint is not None else None
    if origin is not None and anonymous:
        return prepare_collection(collection, origin)
    if client_id is None:
        client_id = os.environ.get("HPC_CAMPAIGN_GLOBUS_CLIENT_ID") or DEFAULT_CLIENT_ID
    try:
        client_id = str(UUID(client_id))
    except ValueError as error:
        raise ValueError("The Globus client ID must be a native app Client UUID") from error

    globus_sdk = import_module("globus_sdk")

    app = globus_sdk.UserApp(
        "hpc-campaign",
        client_id=client_id,
        config=globus_sdk.GlobusAppConfig(token_storage="memory"),
    )
    try:
        request_data_access = True
        if origin is None:
            transfer = globus_sdk.TransferClient(app=app)
            description = transfer.get_endpoint(collection)
            https_server = description.get("https_server")
            if not https_server:
                raise ValueError(f"Globus collection {collection} does not advertise HTTPS access")
            origin = https_origin(https_server)
            if anonymous:
                return prepare_collection(collection, origin)
            request_data_access = description.get("entity_type") == "GCSv5_mapped_collection" and not description.get(
                "high_assurance"
            )

        scope_base = f"https://auth.globus.org/scopes/{collection}"
        scopes = [f"{scope_base}/https"]
        if request_data_access:
            scopes.append(f"{scope_base}/data_access")
        app.add_scope_requirements({collection: scopes})
        app.login()
        token = app.token_storage.get_token_data(collection)
    except (globus_sdk.GlobusError, EOFError) as error:
        # SDK exceptions can contain response bodies. Report only the error type.
        raise GlobusLoginError(f"Globus discovery or authorization failed ({type(error).__name__})") from error
    if not token or not token.access_token:
        raise ValueError(f"Globus Auth did not issue an HTTPS token for collection {collection}")
    return prepare_collection(collection, origin, token)


def main(args=None, prog="hpc_campaign globus"):
    parser = argparse.ArgumentParser(prog=prog)
    commands = parser.add_subparsers(dest="command", required=True)
    login_parser = commands.add_parser("login", help="Resolve a collection and prepare its HTTPS credentials")
    login_parser.add_argument("collection", help="Globus collection UUID")
    login_parser.add_argument(
        "--client-id", help="Override the registered hpc-campaign Client UUID or HPC_CAMPAIGN_GLOBUS_CLIENT_ID"
    )
    login_parser.add_argument(
        "--anonymous",
        action="store_true",
        help="Prepare a profile without a data token",
    )
    login_parser.add_argument(
        "--endpoint",
        help="Known collection HTTPS origin. Skip Transfer API discovery.",
    )
    options = parser.parse_args(args)
    try:
        record = login(options.collection, options.client_id, options.anonymous, endpoint=options.endpoint)
    except ImportError:
        parser.error("install hpc-campaign[globus] to enable Globus login")
    except (ValueError, OSError) as error:
        parser.error(str(error))
    except GlobusLoginError as error:
        parser.exit(1, f"{error}\n")
    else:
        print(f"Prepared Globus collection for ADIOS2 in {record}")
