"""Authenticated HTTPS range reads through Globus, without a real collection.

Run with HPC_CAMPAIGN_TEST_GLOBUS_TAR=1 and a Globus TAR-capable ADIOS2 on
PYTHONPATH. Each reader runs in a child with isolated host and token settings.
"""

import functools
import json
import os
import shutil
import ssl
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
import yaml

from dockerfiles.integration.https_server import RangeRequestHandler, ThreadingHTTPSServer
from tests.globus_tar_helpers import create_campaign
from tests.test_globus_tar_creation import COLLECTION, inputs  # noqa: F401

pytestmark = pytest.mark.skipif(
    os.environ.get("HPC_CAMPAIGN_TEST_GLOBUS_TAR") != "1",
    reason="requires a Globus TAR-capable ADIOS2 build and local TLS server",
)


@pytest.mark.parametrize("authorized", [True, False], ids=["valid-token", "invalid-token"])
@pytest.mark.parametrize("indexed", [False, True], ids=["aca", "acx"])
def test_authenticated_globus_tar_reads(inputs, tmp_path, indexed, authorized):  # noqa: F811
    output = tmp_path / "remote.aca"
    create_campaign(*inputs, output)
    served = tmp_path / "served"
    (served / "private").mkdir(parents=True)
    shutil.copyfile(inputs[0], served / "private/data.tar")
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        capture_output=True,
    )
    requests = []

    class AuthHandler(RangeRequestHandler):
        def send_head(self):
            authorized = self.headers.get("Authorization") == "Bearer local-test-token"
            requests.append((self.path, self.headers.get("Range"), authorized))
            if not authorized:
                self.send_error(401)
                return None
            return super().send_head()

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPSServer(("localhost", 0), functools.partial(AuthHandler, directory=str(served)))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        origin = f"https://localhost:{server.server_port}"
        home = tmp_path / "home"
        config = home / ".config/hpc-campaign"
        credentials = config / "globus"
        credentials.mkdir(parents=True, mode=0o700)
        (config / "hosts.yaml").write_text(
            yaml.safe_dump(
                {COLLECTION: {"globus-https": {"protocol": "https", "endpoint": origin, "ca_file": str(cert)}}}
            )
        )
        record = credentials / f"{COLLECTION}.json"
        record.write_text(
            json.dumps(
                {
                    "origin": origin,
                    "access_token": "local-test-token" if authorized else "invalid-token",
                    "expires_at": int(time.time()) + 3600,
                }
            )
        )
        record.chmod(0o600)
        child = r"""
import sys
from pathlib import Path
import adios2
import numpy as np
from hpc_campaign.index import Index

aca, tar, indexed, root = sys.argv[1:]
root = Path(root)
import tarfile
with tarfile.open(tar) as archive:
    archive.extractall(root / "expected", filter="data")
expected = {}
for dataset in ("heat_10_15.bp", "heat_10_15.h5"):
    with adios2.FileReader(str(root / "expected" / dataset)) as reader:
        for variable in reader.available_variables():
            expected[dataset + "/" + variable] = reader.read(variable)
path = aca
if indexed == "True":
    index = Index(str(root / "remote.acx"), campaign_store=str(root))
    index.add([aca])
    index.close()
    path = str(root / "remote.acx")
import os
if os.environ.get("LIST_ONLY"):
    with adios2.FileReader(path) as reader:
        assert reader.available_variables()
        reader.available_attributes()
    sys.exit(0)
with adios2.FileReader(path) as reader:
    variables = reader.available_variables()
    for suffix, values in expected.items():
        matches = [name for name in variables if name == suffix or name.endswith("/" + suffix)]
        assert len(matches) == 1, (suffix, list(variables))
        np.testing.assert_array_equal(reader.read(matches[0]), values)
    for dataset in ("T_10_15_00000.png", "readme"):
        matches = [name for name in variables if dataset in name]
        assert len(matches) == 1, (dataset, list(variables))
        assert reader.read(matches[0]).tobytes() == (root / "expected" / dataset).read_bytes()
"""
        environment = dict(os.environ, HOME=str(home), ADIOS2_GLOBUS_RUNTIME_DIR=str(credentials))
        listing = subprocess.run(
            [sys.executable, "-c", child, str(output), str(inputs[0]), str(indexed), str(tmp_path)],
            env=dict(environment, LIST_ONLY="1"),
            text=True,
            capture_output=True,
            timeout=15,
        )
        assert listing.returncode == 0, listing.stdout + listing.stderr
        assert requests == [], "Opening and listing must not contact the remote object"
        result = subprocess.run(
            [sys.executable, "-c", child, str(output), str(inputs[0]), str(indexed), str(tmp_path)],
            env=environment,
            text=True,
            capture_output=True,
            timeout=90,
        )
        if not authorized:
            assert result.returncode != 0
            assert requests and any(not accepted for _, _, accepted in requests)
            return
        assert result.returncode == 0, result.stdout + result.stderr
        assert requests and all(authorized for _, _, authorized in requests)
        assert all(path == "/private/data.tar" for path, _, _ in requests)
        assert any(byte_range and not byte_range.startswith("bytes=0-") for _, byte_range, _ in requests)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize("protocol", ["globus", "https", "s3", "ssh", "xrootd"])
def test_list_offline_for_remote_protocols(inputs, tmp_path, protocol):  # noqa: F811
    """Both index creation and ACA/ACX listings must use embedded metadata."""
    import sqlite3

    output = tmp_path / "offline.aca"
    create_campaign(*inputs, output)
    home = tmp_path / "home"
    config = home / ".config/hpc-campaign"
    config.mkdir(parents=True)
    remote = {
        "protocol": protocol,
        "host": "127.0.0.1",
        "port": 1,
        "endpoint": "https://127.0.0.1:1",
        "user": "offline",
        "authentication": "publickey",
        "serverpath": "/nonexistent/server",
        "AWS_EC2_METADATA": False,
    }
    if protocol == "globus":
        remote["protocol"] = "https"
    (config / "hosts.yaml").write_text(yaml.safe_dump({COLLECTION: {"offline": remote}}))
    with sqlite3.connect(output) as connection:
        connection.execute(
            "update host set default_protocol=? where hostname=?",
            (protocol if protocol in ("globus", "https", "s3") else "", COLLECTION),
        )
        connection.execute("update archive set system=?", ("fs" if protocol in ("ssh", "xrootd") else protocol,))
    environment = dict(os.environ, HOME=str(home), ADIOS2_GLOBUS_RUNTIME_DIR=str(config / "no-tokens"))
    child = r"""
import sys
import adios2
from hpc_campaign.index import Index
aca, acx = sys.argv[1:]
index = Index(acx)
index.add([aca])
index.close()
for path in (aca, acx):
    with adios2.FileReader(path) as reader:
        variables = reader.available_variables()
        for dataset in ("heat_10_15.bp", "heat_10_15.h5", "T_10_15_00000.png", "readme"):
            assert any(dataset in name for name in variables), (dataset, variables)
        reader.available_attributes()
"""
    index_path = tmp_path / "offline.acx"
    result = subprocess.run(
        [sys.executable, "-c", child, str(output), str(index_path)],
        env=environment,
        text=True,
        capture_output=True,
        timeout=15,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    bpls = os.environ.get("ADIOS2_TEST_BPLS")
    if bpls:
        for path in (output, index_path):
            result = subprocess.run(
                [bpls, "-l", str(path)], env=environment, text=True, capture_output=True, timeout=10
            )
            assert result.returncode == 0, result.stdout + result.stderr
            assert "heat_10_15.bp/T" in result.stdout
