import json
import os
import stat
import subprocess
import sys
import time

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(REPO, "src")
FAKEBIN = os.path.join(REPO, "tests", "fakebin")
sys.path.insert(0, SRC)

import talkdisk_sql  # noqa: E402

for exe in ("az", "pwsh", "databricks"):
    p = os.path.join(FAKEBIN, exe)
    os.chmod(p, os.stat(p).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Isolated shared folder, local DBs, allowlists, fake az/pwsh on PATH."""
    root = tmp_path / "share"
    files = tmp_path / "prodfiles"
    blobs = tmp_path / "blobs"
    for d in (root, files, blobs):
        d.mkdir()
    values = {
        "TALKDISK_ROOT": str(root),
        "TALKDISK_DATA_DIR": str(tmp_path / "prodlocal" / "data"),   # snapshot etc. never in the project
        "TALKDISK_DB": str(tmp_path / "devlocal" / "jobs.db"),
        "TALKDISK_PROD_DB": str(tmp_path / "prodlocal" / "requests.db"),
        "TALKDISK_KV_DB": str(tmp_path / "devlocal" / "kv.db"),
        "TALKDISK_FILE_ROOTS": str(files),
        "TALKDISK_BLOB_ACCOUNTS": "acct1",
        "FAKE_AZ_ROOT": str(blobs),
        "FAKE_DBX_LOG": str(tmp_path / "dbx.log"),
        "TALKDISK_DATABRICKS_AUDIT": str(tmp_path / "dbx_audit.log"),
        "PATH": FAKEBIN + os.pathsep + os.environ["PATH"],
        "TALKDISK_ENV_FILE": str(tmp_path / "no.env"),
    }
    for k, v in values.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(talkdisk_sql, "_ENV_LOADED", True)  # tests set env directly
    ns = type("Env", (), {})()
    ns.tmp, ns.root, ns.files, ns.blobs = tmp_path, str(root), files, blobs
    ns.approval_dir = str(tmp_path / "prodlocal" / "approvals")
    ns.container = blobs / "acct1" / "raw"
    ns.container.mkdir(parents=True)
    return ns


class AgentProc:
    def __init__(self, env, *extra):
        self.env = env
        self.proc = subprocess.Popen(
            [sys.executable, os.path.join(SRC, "prod_agent.py"), "--interval", "0.2",
             "--approval-dir", env.approval_dir, *extra],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=dict(os.environ))
        deadline = time.time() + 10
        while not os.path.exists(os.path.join(env.root, "agent.heartbeat")):
            if time.time() > deadline:
                raise RuntimeError("agent did not start")
            time.sleep(0.05)

    def stop(self):
        self.proc.terminate()
        self.proc.wait(5)


@pytest.fixture
def agent(env):
    started = []

    def start(*extra):
        a = AgentProc(env, *extra)
        started.append(a)
        return a
    yield start
    for a in started:
        a.stop()


def read_log(env):
    with open(os.path.join(env.root, "agent.log"), encoding="utf-8") as fh:
        return fh.read()


def az_calls(env):
    p = os.path.join(str(env.blobs), ".calls.log")
    if not os.path.exists(p):
        return []
    with open(p) as fh:
        return [json.loads(line) for line in fh]
