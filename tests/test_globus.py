import json
import stat
import sys
from types import SimpleNamespace

import pytest
import yaml

from hpc_campaign import globus
from hpc_campaign.manager import Manager

COLLECTION = "57618e0a-2c99-45ff-9694-24141b92fa17"
CLIENT = "93ec0ee6-372d-4315-a5e0-acc52f779108"
ORIGIN = "https://collection.example.org"


@pytest.mark.parametrize(
    ("endpoint_type", "ha", "anonymous", "scope_suffixes"),
    [
        ("GCSv5_guest_collection", False, False, ["https"]),
        ("GCSv5_mapped_collection", False, False, ["https", "data_access"]),
        ("GCSv5_mapped_collection", True, False, ["https"]),
        ("GCSv5_guest_collection", False, True, []),
    ],
)
def test_globus_login(tmp_path, monkeypatch, endpoint_type, ha, anonymous, scope_suffixes):
    runtime = tmp_path / "runtime"
    monkeypatch.setattr(globus.Path, "home", lambda: tmp_path)
    monkeypatch.setenv("ADIOS2_GLOBUS_RUNTIME_DIR", str(runtime))
    token = SimpleNamespace(access_token="fixture-token", expires_at_seconds=123456)
    app = SimpleNamespace(
        add_scope_requirements=lambda scopes: captured.append(scopes),
        login=lambda: captured.append("login"),
        token_storage=SimpleNamespace(get_token_data=lambda _: token),
    )
    endpoint = {"https_server": ORIGIN, "entity_type": endpoint_type, "high_assurance": ha}
    captured = []
    monkeypatch.setitem(
        sys.modules,
        "globus_sdk",
        SimpleNamespace(
            UserApp=lambda *_, **kwargs: app,
            GlobusAppConfig=SimpleNamespace,
            TransferClient=lambda **_: SimpleNamespace(get_endpoint=lambda _: endpoint),
        ),
    )
    hosts = globus.login(COLLECTION, CLIENT, anonymous)
    assert yaml.safe_load(hosts.read_text())[COLLECTION]["globus-https"]["endpoint"] == ORIGIN
    record = runtime / f"{COLLECTION}.json"
    if anonymous:
        assert captured == []
        assert not runtime.exists()
    else:
        assert stat.S_IMODE(runtime.stat().st_mode) == 0o700
        assert stat.S_IMODE(record.stat().st_mode) == 0o600
        assert captured == [
            {COLLECTION: [f"https://auth.globus.org/scopes/{COLLECTION}/{scope}" for scope in scope_suffixes]},
            "login",
        ]
        assert json.loads(record.read_text()) == {
            "origin": ORIGIN,
            "access_token": "fixture-token",
            "expires_at": 123456,
        }


@pytest.mark.parametrize(
    ("override", "environment", "expected"),
    [(None, None, globus.DEFAULT_CLIENT_ID), (None, CLIENT, CLIENT), (CLIENT, COLLECTION, CLIENT)],
)
def test_login_client_id_precedence(monkeypatch, override, environment, expected):
    class LoginStarted(Exception):
        pass

    def user_app(*_, client_id, **kwargs):
        assert client_id == expected
        raise LoginStarted

    monkeypatch.setitem(sys.modules, "globus_sdk", SimpleNamespace(UserApp=user_app, GlobusAppConfig=SimpleNamespace))
    monkeypatch.delenv("HPC_CAMPAIGN_GLOBUS_CLIENT_ID", raising=False)
    if environment is not None:
        monkeypatch.setenv("HPC_CAMPAIGN_GLOBUS_CLIENT_ID", environment)
    with pytest.raises(LoginStarted):
        globus.login(COLLECTION, override)


def test_configure_public_endpoint_without_globus_auth(tmp_path, monkeypatch):
    monkeypatch.setattr(globus.Path, "home", lambda: tmp_path)
    monkeypatch.setenv("ADIOS2_GLOBUS_RUNTIME_DIR", str(tmp_path / "runtime"))
    monkeypatch.delenv("HPC_CAMPAIGN_GLOBUS_CLIENT_ID", raising=False)
    monkeypatch.setitem(sys.modules, "globus_sdk", None)
    hosts = tmp_path / ".config/hpc-campaign/hosts.yaml"
    hosts.parent.mkdir(parents=True)
    original = "# Existing host comment\nexample: local\n"
    hosts.write_text(original)
    command = ["login", "--anonymous", "--endpoint", ORIGIN, COLLECTION]
    globus.main(command)
    contents = hosts.read_text()
    assert contents.startswith(original)
    assert yaml.safe_load(contents) == {
        "example": "local",
        COLLECTION: {"globus-https": {"protocol": "https", "endpoint": ORIGIN}},
    }
    assert not (tmp_path / "runtime").exists()
    globus.main(command)
    assert hosts.read_text() == contents


def test_anonymous_setup_removes_legacy_record(tmp_path, monkeypatch):
    monkeypatch.setattr(globus.Path, "home", lambda: tmp_path)
    runtime = tmp_path / "runtime"
    monkeypatch.setenv("ADIOS2_GLOBUS_RUNTIME_DIR", str(runtime))
    runtime.mkdir(mode=0o700)
    old = runtime / f"{COLLECTION}.json"
    old.write_text(json.dumps({"origin": ORIGIN}))
    globus.prepare_collection(COLLECTION, ORIGIN)
    assert not old.exists()


def test_existing_host_endpoint_requires_explicit_edit(tmp_path, monkeypatch):
    monkeypatch.setattr(globus.Path, "home", lambda: tmp_path)
    monkeypatch.setenv("ADIOS2_GLOBUS_RUNTIME_DIR", str(tmp_path / "runtime"))
    hosts = globus.prepare_collection(COLLECTION, ORIGIN)
    text = hosts.read_text()
    with pytest.raises(ValueError, match="Update the HTTPS endpoint"):
        globus.prepare_collection(COLLECTION, "https://different.example.org")
    assert hosts.read_text() == text


def test_login_with_explicit_endpoint_requests_both_scopes_once(tmp_path, monkeypatch):
    monkeypatch.setattr(globus.Path, "home", lambda: tmp_path)
    runtime = tmp_path / "runtime"
    monkeypatch.setenv("ADIOS2_GLOBUS_RUNTIME_DIR", str(runtime))
    calls = []
    token = SimpleNamespace(access_token="fixture-token", expires_at_seconds=123456)
    app = SimpleNamespace(
        add_scope_requirements=calls.append,
        login=lambda: calls.append("login"),
        token_storage=SimpleNamespace(get_token_data=lambda collection: token if collection == COLLECTION else None),
    )
    monkeypatch.setitem(
        sys.modules, "globus_sdk", SimpleNamespace(UserApp=lambda *_, **__: app, GlobusAppConfig=SimpleNamespace)
    )

    globus.main(["login", "--endpoint", ORIGIN, COLLECTION, "--client-id", CLIENT])

    scope_base = f"https://auth.globus.org/scopes/{COLLECTION}"
    assert calls == [{COLLECTION: [f"{scope_base}/https", f"{scope_base}/data_access"]}, "login"]
    assert json.loads((runtime / f"{COLLECTION}.json").read_text()) == {
        "origin": ORIGIN,
        "access_token": token.access_token,
        "expires_at": token.expires_at_seconds,
    }
    hosts = tmp_path / ".config/hpc-campaign/hosts.yaml"
    assert yaml.safe_load(hosts.read_text())[COLLECTION]["globus-https"]["endpoint"] == ORIGIN


def test_login_reports_sdk_error_without_response(monkeypatch, capsys):
    class SDKError(Exception):
        pass

    def fail_login():
        raise SDKError("sensitive response fixture")

    app = SimpleNamespace(add_scope_requirements=lambda _: None, login=fail_login)
    monkeypatch.setitem(
        sys.modules,
        "globus_sdk",
        SimpleNamespace(UserApp=lambda *_, **__: app, GlobusAppConfig=SimpleNamespace, GlobusError=SDKError),
    )
    with pytest.raises(SystemExit) as error:
        globus.main(["login", "--endpoint", ORIGIN, COLLECTION, "--client-id", CLIENT])

    assert error.value.code == 1
    diagnostic = capsys.readouterr().err
    assert "Globus discovery or authorization failed (SDKError)" in diagnostic
    assert "sensitive response fixture" not in diagnostic


def test_reject_insecure_runtime_directory(tmp_path, monkeypatch):
    monkeypatch.setenv("ADIOS2_GLOBUS_RUNTIME_DIR", str(tmp_path))
    tmp_path.chmod(0o755)
    token = SimpleNamespace(access_token="fixture-token", expires_at_seconds=123456)
    with pytest.raises(ValueError, match="owner-only"):
        globus.write_runtime_record(COLLECTION, ORIGIN, token)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("collection_name", ["", "ESnet CERN DTN"])
def test_globus_campaign_storage(tmp_path, collection_name):
    manager = Manager("globus.aca", campaign_store=str(tmp_path))
    try:
        host, directory, archive = manager.add_archival_storage(
            "globus", COLLECTION, "/dataset", longhostname=collection_name
        )
        assert manager.cur.execute("select longhostname from host where rowid = ?", (host,)).fetchone()[0] == (
            collection_name or COLLECTION
        )
        assert tuple(
            manager.cur.execute("select hostname, default_protocol from host where rowid = ?", (host,)).fetchone()
        ) == (COLLECTION, "globus")
        assert tuple(
            manager.cur.execute("select dirid, system from archive where rowid = ?", (archive,)).fetchone()
        ) == (directory, "globus")
        with pytest.raises(ValueError, match="absolute collection path"):
            manager.add_archival_storage("globus", COLLECTION, "relative")
        _, _, tar_archive = manager.add_archival_storage("globus", COLLECTION, "/dataset", tarfilename="archive.tar")
        assert tuple(
            manager.cur.execute("select tarname, system from archive where rowid = ?", (tar_archive,)).fetchone()
        ) == ("archive.tar", "globus")
    finally:
        manager.close()
