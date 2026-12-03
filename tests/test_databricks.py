import json

import pytest

import talkdisk_databricks as tdb
from test_mcp import server  # noqa: F401  (fixture)

HOST = "https://adb-123.4.azuredatabricks.net"


def calls(env):
    return [json.loads(line) for line in (env.tmp / "dbx.log").read_text().splitlines()]


def test_run_injects_profile_and_json(env, monkeypatch):
    monkeypatch.setenv("DATABRICKS_TOKEN", "secret")
    r = tdb.run("prod-eu", ["jobs", "list"])
    assert r["exit_code"] == 0
    c = calls(env)[0]
    assert c["argv"] == ["jobs", "list", "--profile", "prod-eu", "--output", "json"]
    assert not c["has_token_env"]  # ambient credentials never leak into the call
    assert "prod-eu" in (env.tmp / "dbx_audit.log").read_text()


def test_run_accepts_command_string_and_keeps_explicit_output(env):
    tdb.run("p1", "databricks clusters list -o text")
    assert calls(env)[0]["argv"] == ["clusters", "list", "-o", "text", "--profile", "p1"]


@pytest.mark.parametrize("args", [
    ["jobs", "delete", "1"], ["jobs", "delete", "get"], ["jobs", "run-now", "1"], ["clusters", "create"],
    ["api", "post", "/api/2.0/jobs/delete"], ["fs", "rm", "dbfs:/x"], ["auth", "token"], ["secrets", "get-secret"],
    ["configure"], ["jobs", "list", "--profile", "other"], ["jobs", "list", "--host=https://x"],
    ["jobs", "list", "--token", "t"], ["account", "users", "delete"], [], ["--version"],
])
def test_run_rejects(env, args):
    with pytest.raises(tdb.DatabricksRejected):
        tdb.run("p1", args)
    assert not (env.tmp / "dbx.log").exists()


@pytest.mark.parametrize("args", [
    ["jobs", "get-run", "5"], ["current-user", "me"], ["api", "get", "/api/2.0/clusters/list"],
    ["fs", "ls", "dbfs:/"], ["account", "users", "list"], ["tables", "exists", "a.b.c"],
])
def test_run_allows_reads(env, args):
    assert tdb.run("p1", args)["exit_code"] == 0


def test_write_mode_lifts_verb_check_but_not_group_block(env, monkeypatch):
    monkeypatch.setenv(tdb.WRITE_ENV, "1")
    assert tdb.run("p1", ["jobs", "run-now", "1"])["exit_code"] == 0
    with pytest.raises(tdb.DatabricksRejected):
        tdb.run("p1", ["secrets", "list-scopes"])


@pytest.mark.parametrize("profile", [None, "", "-x", "a b", "a;b", "../x"])
def test_profile_validation(env, profile):
    with pytest.raises(tdb.DatabricksRejected):
        tdb.run(profile, ["jobs", "list"])


def test_profile_allowlist(env, monkeypatch):
    monkeypatch.setenv(tdb.PROFILES_ENV, "prod-eu,prod-us")
    assert tdb.run("prod-us", ["jobs", "list"])["exit_code"] == 0
    with pytest.raises(tdb.DatabricksRejected):
        tdb.run("dev", ["jobs", "list"])


def test_login_and_host_check(env):
    r = tdb.login("prod-eu", HOST + "/")
    assert r["exit_code"] == 0 and "prod-eu" in r["stdout"]
    assert calls(env)[0]["argv"] == ["auth", "login", "--host", HOST, "--profile", "prod-eu"]
    for bad in ("http://adb-1.azuredatabricks.net", "https://evil.com", "https://x.azuredatabricks.net.evil.com",
                "https://x.azuredatabricks.net/path", None):
        with pytest.raises(tdb.DatabricksRejected):
            tdb.login("prod-eu", bad)


def test_expired_profile_hint(env, monkeypatch):
    monkeypatch.setenv("FAKE_DBX_EXPIRED", "1")
    r = tdb.run("prod-eu", ["jobs", "list"])
    assert r["exit_code"] == 1 and "action=login" in r["hint"]


def test_missing_cli(env, monkeypatch):
    monkeypatch.setenv("PATH", "/nonexistent")
    with pytest.raises(tdb.DatabricksConfigError):
        tdb.profiles()


def test_via_mcp(env, server):  # noqa: F811
    err, r = server.tool("dev_databricks", action="profiles")
    assert not err and json.loads(r["stdout"])["profiles"][0]["name"] == "prod-eu"
    err, r = server.tool("dev_databricks", action="run", profile="prod-eu", args=["jobs", "list"])
    assert not err and json.loads(r["stdout"])["echo"][:2] == ["jobs", "list"]
    err, r = server.tool("dev_databricks", action="run", profile="prod-eu", args=["jobs", "delete", "1"])
    assert err and "read-only" in r
    err, r = server.tool("dev_databricks", action="run", args=["jobs", "list"])
    assert err and "profile" in r
    err, r = server.tool("dev_databricks", action="nope")
    assert err


def test_default_data_dir_is_project_local_and_gitignored(monkeypatch):
    import os
    import subprocess
    import talkdisk_common as tc
    for v in ("TALKDISK_DATA_DIR", "TALKDISK_DB", "TALKDISK_KV_DB"):
        monkeypatch.delenv(v, raising=False)
    assert tc.resolve_db() == os.path.join(tc.DEFAULT_DATA_DIR, "jobs.db")
    assert tc.DEFAULT_DATA_DIR.startswith(os.path.dirname(os.path.dirname(os.path.abspath(tdb.__file__))))
    assert subprocess.run(["git", "check-ignore", "-q", tc.resolve_db()], cwd=os.path.dirname(tc.DEFAULT_DATA_DIR)).returncode == 0
    monkeypatch.setenv("TALKDISK_DATA_DIR", "/tmp/x")
    assert tc.resolve_db(default="kv.db") == "/tmp/x/kv.db"


def test_shared_root_from_flag_env_or_dotenv(env, monkeypatch):
    import talkdisk_common as tc
    monkeypatch.setenv("TALKDISK_ROOT", "x")      # lets monkeypatch undo what the .env loader sets
    monkeypatch.delenv("TALKDISK_ROOT")
    (env.tmp / "my.env").write_text("TALKDISK_ROOT=/mnt/c/talkdisk\n")
    monkeypatch.setenv("TALKDISK_ENV_FILE", str(env.tmp / "my.env"))
    assert tc.resolve_root("/explicit") == "/explicit"
    assert tc.resolve_root() == "/mnt/c/talkdisk"            # from .env
    monkeypatch.setenv("TALKDISK_ROOT", "\\\\tsclient\\Z\\talkdisk")
    assert tc.resolve_root() == "\\\\tsclient\\Z\\talkdisk"  # real env beats .env
    monkeypatch.delenv("TALKDISK_ROOT")
    (env.tmp / "my.env").write_text("# nothing\n")
    with pytest.raises(SystemExit):
        tc.resolve_root()
