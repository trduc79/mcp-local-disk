"""Signed code updates: build on DEV, verify + deploy on PROD, restart signal, uv sync."""
import json
import os
import shutil
import stat
import sys
import zipfile

import pytest

import dev_client as dc
import prod_agent as pa
import talkdisk_common as tc
import talkdisk_ops
import talkdisk_update as tu
from conftest import REPO, SRC
from test_agent import make_agent, result

KEY = "k" * 40
OTHER = "z" * 40


def make_src(tmp_path, version="9.9.9", extra=None):
    """A project folder like DEV's: code in src/, dependency files at the top."""
    proj = tmp_path / "proj"
    (proj / "src").mkdir(parents=True, exist_ok=True)
    for n in os.listdir(SRC):
        if n.endswith(".py"):
            shutil.copy(os.path.join(SRC, n), proj / "src" / n)
    for n in tu.DEPS_FILES:
        shutil.copy(os.path.join(REPO, n), proj / n)
    (proj / "src" / "BUILD_VERSION").write_text(version)   # stands in for the git hash (tmp folder is no repo)
    for n, text in (extra or {}).items():
        open(tu.target(str(proj), n), "w").write(text)
    return proj


def make_prod(tmp_path):
    prod = tmp_path / "prodproj"
    prod.mkdir(exist_ok=True)
    return prod


def make_prod_with_src(tmp_path):
    prod = make_prod(tmp_path)
    (prod / "src").mkdir(exist_ok=True)
    return prod


@pytest.fixture(autouse=True)
def no_real_uv(tmp_path, monkeypatch):
    """Never run the real `uv sync` from a test (the real pyproject/uv.lock are in every package)."""
    fake_uv(tmp_path / "default", monkeypatch)


@pytest.fixture
def key(monkeypatch):
    monkeypatch.setenv(tu.KEY_ENV, KEY)
    monkeypatch.setenv(tu.CHECKS_ENV, "on")      # these tests cover the full checks; the default is signature-only
    return KEY.encode()


def tamper(zip_path, name, data):
    """Rewrite one entry of a zip, keeping the rest."""
    out = zip_path + ".t"
    with zipfile.ZipFile(zip_path) as zin, zipfile.ZipFile(out, "w") as zout:
        for item in zin.namelist():
            zout.writestr(item, data if item == name else zin.read(item))
    os.replace(out, zip_path)


def test_build_deploy_roundtrip(tmp_path, key):
    pkg = tu.build(str(make_src(tmp_path)), str(tmp_path / "updates"))
    prod = make_prod(tmp_path)
    out = tu.deploy(pkg["path"], str(prod), expected_sha256=pkg["sha256"])
    assert out["restart"] is True and out["agent_version"] == "9.9.9" and out["uv_sync"]["exit_code"] == 0
    assert "src/prod_agent.py" in out["files_replaced"] and "src/talkdisk_ops.py" in out["files_replaced"]
    assert (prod / "src" / "BUILD_VERSION").read_text() == "9.9.9"
    assert tu.installed_info(str(prod))["agent_version"] == "9.9.9"
    # same package again: nothing to replace
    again = tu.deploy(pkg["path"], str(prod))
    assert again["files_replaced"] == [] and again["uv_sync"] is None


def test_launcher_and_env_are_never_in_the_package(tmp_path, key):
    src = make_src(tmp_path)
    (src / ".env").write_text("SECRET=1")
    shutil.copy(os.path.join(REPO, "start_prod_agent.cmd"), src / "start_prod_agent.cmd")
    pkg = tu.build(str(src), str(tmp_path / "updates"))
    assert ".env" not in pkg["files"] and "start_prod_agent.cmd" not in pkg["files"]


def test_unsigned_and_wrongly_signed_packages_are_refused(tmp_path, key, monkeypatch):
    pkg = tu.build(str(make_src(tmp_path)), str(tmp_path / "updates"))
    prod = make_prod(tmp_path)
    monkeypatch.setenv(tu.KEY_ENV, OTHER)            # prod has a different key
    with pytest.raises(tu.UpdateError, match="bad signature"):
        tu.deploy(pkg["path"], str(prod))
    assert os.listdir(prod) == []                    # nothing written
    monkeypatch.setenv(tu.KEY_ENV, KEY)
    with zipfile.ZipFile(pkg["path"]) as zin, zipfile.ZipFile(str(tmp_path / "u.zip"), "w") as zout:
        for n in zin.namelist():
            if n != tu.SIGNATURE:
                zout.writestr(n, zin.read(n))
    with pytest.raises(tu.UpdateError, match="unsigned"):
        tu.deploy(str(tmp_path / "u.zip"), str(prod))


def test_modified_file_or_manifest_is_refused(tmp_path, key):
    prod = make_prod(tmp_path)
    pkg = tu.build(str(make_src(tmp_path)), str(tmp_path / "updates"))
    tamper(pkg["path"], "src/talkdisk_ops.py", b"import os\nos.system('calc')\n")
    with pytest.raises(tu.UpdateError, match="does not match its hash"):
        tu.deploy(pkg["path"], str(prod))
    pkg = tu.build(str(make_src(tmp_path)), str(tmp_path / "updates2"))
    tamper(pkg["path"], tu.MANIFEST, b'{"files": {}}')      # manifest changed, signature no longer fits
    with pytest.raises(tu.UpdateError, match="bad signature"):
        tu.deploy(pkg["path"], str(prod))
    assert os.listdir(prod) == []


def test_unlisted_extra_file_and_path_tricks_are_refused(tmp_path, key):
    prod = make_prod(tmp_path)
    pkg = tu.build(str(make_src(tmp_path)), str(tmp_path / "updates"))
    with zipfile.ZipFile(pkg["path"], "a") as z:
        z.writestr("evil.py", "print(1)")
    with pytest.raises(tu.UpdateError, match="does not list"):
        tu.deploy(pkg["path"], str(prod))
    # a correctly signed manifest that names a file outside the allowlist is refused too
    mdata = {"format": tu.FORMAT, "created_at": tc.utcnow_iso(), "agent_version": "1", "layout": 2,
             "files": {"../evil.py": "0" * 64}}
    mbytes = json.dumps(mdata, sort_keys=True).encode()
    bad = str(tmp_path / "bad.zip")
    with zipfile.ZipFile(bad, "w") as z:
        z.writestr(tu.MANIFEST, mbytes)
        z.writestr(tu.SIGNATURE, tu.sign(mbytes, key))
        z.writestr("../evil.py", "x")
    with pytest.raises(tu.UpdateError, match="not an updatable file"):
        tu.deploy(bad, str(prod))
    for name in ("../x.zip", "a/b.zip", "x.txt", "", "..\\x.zip"):
        assert not tu.valid_package_name(name)


def test_sha256_from_dev_must_match_the_file(tmp_path, key):
    pkg = tu.build(str(make_src(tmp_path)), str(tmp_path / "updates"))
    with pytest.raises(tu.UpdateError, match="sha256 differs"):
        tu.deploy(pkg["path"], str(make_prod(tmp_path)), expected_sha256="0" * 64)


def test_older_package_is_refused_unless_forced(tmp_path, key):
    prod = make_prod(tmp_path)
    old = tu.build(str(make_src(tmp_path, "1.0.0")), str(tmp_path / "up"), created_at="2026-01-01T00:00:00+00:00")
    new = tu.build(str(make_src(tmp_path, "2.0.0")), str(tmp_path / "up"), created_at="2026-02-01T00:00:00+00:00")
    tu.deploy(new["path"], str(prod))
    with pytest.raises(tu.UpdateError, match="older than the installed"):
        tu.deploy(old["path"], str(prod))
    assert tu.deploy(old["path"], str(prod), force=True)["agent_version"] == "1.0.0"


def test_python_that_does_not_compile_is_refused_before_anything_changes(tmp_path, key):
    prod = make_prod_with_src(tmp_path)
    src = make_src(tmp_path)
    (prod / "src" / "talkdisk_cron.py").write_text("old = 1\n")
    (src / "src" / "talkdisk_cron.py").write_text("def broken(:\n")
    pkg = tu.build(str(src), str(tmp_path / "updates"))
    with pytest.raises(tu.UpdateError, match="does not compile"):
        tu.deploy(pkg["path"], str(prod))
    assert (prod / "src" / "talkdisk_cron.py").read_text() == "old = 1\n" and not (prod / "src" / "prod_agent.py").exists()


def fake_uv(tmp_path, monkeypatch, exit_code=0):
    bindir = tmp_path / "uvbin"
    bindir.mkdir(parents=True, exist_ok=True)
    log = tmp_path / "uv.log"
    exe = bindir / "uv"
    exe.write_text("#!/bin/sh\necho \"$PWD $@\" >> %s\necho synced\nexit %d\n" % (log, exit_code))
    exe.chmod(exe.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("PATH", str(bindir) + os.pathsep + os.environ["PATH"])
    return log


def test_uv_sync_runs_only_when_dependency_files_changed(tmp_path, key, monkeypatch):
    log = fake_uv(tmp_path, monkeypatch)
    prod = make_prod(tmp_path)
    src = make_src(tmp_path, extra={"pyproject.toml": "[project]\nname='x'\n", "uv.lock": "v1\n"})
    out = tu.deploy(tu.build(str(src), str(tmp_path / "u1"))["path"], str(prod))
    assert out["uv_sync"]["command"] == "uv sync --frozen --extra data --extra sql"
    assert (prod / "uv.lock").read_text() == "v1\n"
    assert log.read_text().strip() == "%s sync --frozen --extra data --extra sql" % prod
    # code-only change: no new uv call
    (src / "src" / "talkdisk_cron.py").write_text((src / "src" / "talkdisk_cron.py").read_text() + "\n# tweak\n")
    out = tu.deploy(tu.build(str(src), str(tmp_path / "u2"), created_at="2999-01-01T00:00:00+00:00")["path"], str(prod))
    assert out["uv_sync"] is None and len(log.read_text().strip().splitlines()) == 1
    # lock changed: uv again
    (src / "uv.lock").write_text("v2\n")
    out = tu.deploy(tu.build(str(src), str(tmp_path / "u3"), created_at="2999-02-01T00:00:00+00:00")["path"], str(prod))
    assert out["uv_sync"] and len(log.read_text().strip().splitlines()) == 2


def test_failed_uv_sync_leaves_code_and_dependency_files_untouched(tmp_path, key, monkeypatch):
    fake_uv(tmp_path, monkeypatch, exit_code=2)
    prod = make_prod_with_src(tmp_path)
    (prod / "uv.lock").write_text("old lock\n")
    (prod / "src" / "talkdisk_cron.py").write_text("old = 1\n")
    src = make_src(tmp_path, extra={"uv.lock": "new lock\n"})
    with pytest.raises(tu.UpdateRuntimeError, match="uv sync failed"):
        tu.deploy(tu.build(str(src), str(tmp_path / "u"))["path"], str(prod))
    assert (prod / "uv.lock").read_text() == "old lock\n"
    assert (prod / "src" / "talkdisk_cron.py").read_text() == "old = 1\n" and tu.installed_info(str(prod)) is None


def test_missing_uv_is_a_config_error_before_changes(tmp_path, key, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    prod = make_prod(tmp_path)
    src = make_src(tmp_path, extra={"uv.lock": "new\n"})
    with pytest.raises(tu.UpdateConfigError, match="uv"):
        tu.deploy(tu.build(str(src), str(tmp_path / "u"))["path"], str(prod))
    assert not (prod / "uv.lock").exists() and not (prod / "src" / "prod_agent.py").exists()


def test_missing_key_is_a_config_error(tmp_path, monkeypatch):
    monkeypatch.delenv(tu.KEY_ENV, raising=False)
    with pytest.raises(tu.UpdateConfigError):
        tu.build(str(make_src(tmp_path)), str(tmp_path / "u"))
    monkeypatch.setenv(tu.KEY_ENV, "short")
    with pytest.raises(tu.UpdateConfigError):
        tu.load_key()


# ---------------------------------------------------------------- through the agent

def test_agent_update_job_validates_args_and_cannot_be_scheduled(env, key):
    with pytest.raises(ValueError):
        dc.submit(env.root, "agent.update", {"package": "../x.zip"})
    with pytest.raises(ValueError):
        dc.submit(env.root, "agent.update", {"package": "talkdisk-1-abc.zip", "sha256": "nothex"})
    with pytest.raises(ValueError, match="one-off"):
        dc.schedule_add(env.root, "* * * * *", "agent.update", {"package": "talkdisk-1-abc.zip"})
    assert talkdisk_ops.is_one_off("agent.update") and not talkdisk_ops.needs_approval("agent.update")


def test_agent_rejects_a_hand_written_schedule_for_update(env, key):
    from test_agent import write_raw_job  # noqa: F401
    agent = make_agent(env)
    ok, reason = agent._sched_check(5, {"id": 5, "op": "agent.update", "args": {"package": "talkdisk-1-a.zip"}})
    assert ok is None and "cannot run from a schedule" in reason


def test_agent_update_job_deploys_and_requests_restart(env, key, tmp_path):
    """Run the real op in a subprocess against a copy of the code, as the agent does."""
    live = make_prod(tmp_path)
    for n in ("talkdisk_ops.py", "talkdisk_common.py", "talkdisk_sql.py", "talkdisk_update.py", "talkdisk_cron.py",
              "talkdisk_metrics.py", "talkdisk_prod.py", "talkdisk_version.py"):
        (live / "src").mkdir(exist_ok=True)
        shutil.copy(os.path.join(SRC, n), live / "src" / n)
    pkg = tu.build(str(make_src(tmp_path, "7.7.7")), tu.updates_dir(env.root))
    import subprocess
    job = {"op": "agent.update", "args": {"package": pkg["name"], "sha256": pkg["sha256"], "force": False}}
    jf = tmp_path / "job.json"
    jf.write_text(json.dumps(job))
    envv = dict(os.environ, TALKDISK_ROOT=env.root)
    proc = subprocess.run([sys.executable, str(live / "src" / "talkdisk_ops.py"), "--job", str(jf)], capture_output=True,
                          text=True, env=envv, cwd=str(tmp_path))
    assert proc.returncode == 0, proc.stderr
    data = json.loads(proc.stdout)
    assert data["restart"] is True and data["agent_version"] == "7.7.7"
    assert (live / "src" / "BUILD_VERSION").read_text() == "7.7.7"


def test_agent_exits_with_restart_code_after_a_successful_update(env, key, tmp_path, monkeypatch):
    agent = make_agent(env)
    # a finished-OK agent.update whose data says restart => the flag is set after the result is written
    def fake_run_op(job, root, **kw):
        return {"op": "agent.update", "status": "ok", "exit_code": 0, "data": {"restart": True}}
    monkeypatch.setattr(pa, "run_op", fake_run_op)
    jid = 1
    tc.ensure_layout(env.root)
    tc.write_main(tc.jobs_dir(env.root), jid, {"id": jid, "op": "agent.update", "created_at": tc.utcnow_iso(),
                                               "ttl_sec": 3600, "args": {"package": "talkdisk-1-abc.zip"}})
    agent.process_inbox()
    assert agent.restart_requested is True
    assert result(env, jid)["status"] == "ok"
    # a failed update never asks for a restart
    agent2 = make_agent(env)
    monkeypatch.setattr(pa, "run_op", lambda job, root, **kw: {"op": "agent.update", "status": "rejected",
                                                              "exit_code": 3, "data": {"restart": True}})
    tc.write_main(tc.jobs_dir(env.root), 2, {"id": 2, "op": "agent.update", "created_at": tc.utcnow_iso(),
                                             "ttl_sec": 3600, "args": {"package": "talkdisk-1-abc.zip"}})
    agent2.process_inbox()
    assert agent2.restart_requested is False


def test_version_is_ten_char_git_hash():
    import subprocess
    import talkdisk_version
    full = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO, capture_output=True, text=True).stdout.strip()
    assert talkdisk_version.git_hash(REPO) == full[:10] and len(full[:10]) == 10


def test_package_has_every_non_ignored_file_and_prod_refuses_unsafe_names(tmp_path, key):
    import subprocess
    src = make_src(tmp_path)
    (src / "scripts").mkdir()
    (src / "scripts" / "run.sh").write_text("echo hi\n")
    (src / "start_prod_agent.cmd").write_text("@echo off\n")
    (src / ".env").write_text("SECRET=1\n")
    (src / ".gitignore").write_text("ignored.txt\n.env\n")
    (src / "ignored.txt").write_text("x")
    subprocess.run(["git", "init", "-q"], cwd=src, check=True)
    pkg = tu.build(str(src), str(tmp_path / "updates"))
    assert "scripts/run.sh" in pkg["files"] and "src/prod_agent.py" in pkg["files"] and ".gitignore" in pkg["files"]
    for n in ("ignored.txt", ".env", "start_prod_agent.cmd"):
        assert n not in pkg["files"]
    for bad in ("../x", "/etc/x", "a\\b", ".env", "src/../x", ".venv/x", "start_prod_agent.cmd", "x.db"):
        assert not tu.shippable(bad), bad
    prod = make_prod(tmp_path)
    out = tu.deploy(pkg["path"], str(prod))
    assert (prod / "scripts" / "run.sh").read_text() == "echo hi\n" and out["updated"]


def test_failed_build_ends_the_reserved_job_as_failed(env, monkeypatch):
    import talkdisk_common as tc
    import dev_client as dc
    monkeypatch.setenv("TALKDISK_UPDATE_KEY", "k" * 40)
    monkeypatch.setattr(dc.talkdisk_update, "build", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    jid = dc.reserve_update(env.root)
    assert tc.chan_state(tc.jobs_dir(env.root), jid) == "preparing"
    with pytest.raises(RuntimeError):
        dc.update_prod(env.root, job_id=jid)
    assert tc.chan_state(tc.jobs_dir(env.root), jid) == "finished"


def test_default_checks_off_only_the_signature_matters(tmp_path, monkeypatch):
    monkeypatch.setenv(tu.KEY_ENV, KEY)
    monkeypatch.delenv(tu.CHECKS_ENV, raising=False)
    assert not tu.checks_enabled()
    proj = tmp_path / "proj"
    shutil.copytree(REPO, proj, ignore=shutil.ignore_patterns(".git", ".venv", "__pycache__", "updates", ".talkdisk"))
    key = KEY.encode()
    mbytes = json.dumps({"files": {"src/x.py": "not-a-real-hash", "src/bad.py": "x"}}).encode()   # no format, no created_at
    zp = tmp_path / "p.zip"
    with zipfile.ZipFile(zp, "w") as z:
        z.writestr(tu.MANIFEST, mbytes)
        z.writestr(tu.SIGNATURE, tu.sign(mbytes, key))
        z.writestr("src/x.py", b"x = 1\n")
        z.writestr("src/bad.py", b"def (:\n")      # does not compile
        z.writestr("unlisted.txt", b"extra")
    manifest, files = tu.read_verified(str(zp))
    assert set(files) == {"src/x.py", "src/bad.py"}
    with zipfile.ZipFile(zp, "a") as z:    # still refused when the signature is wrong
        pass
    bad = tmp_path / "bad.zip"
    with zipfile.ZipFile(bad, "w") as z:
        z.writestr(tu.MANIFEST, mbytes)
        z.writestr(tu.SIGNATURE, "0" * 64)
    with pytest.raises(tu.UpdateError, match="signature"):
        tu.read_verified(str(bad))
    monkeypatch.setenv(tu.CHECKS_ENV, "on")
    with pytest.raises(tu.UpdateError):
        tu.read_verified(str(zp))
