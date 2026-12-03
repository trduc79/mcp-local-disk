"""Stopping tasks (stop.json + ping), run timeout (10 min default) and queue timeout (6 h)."""
import os
import subprocess
import sys
import textwrap
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

import dev_client as dc
import prod_agent as pa
import talkdisk_common as tc
from test_agent import approve_cli, make_agent, result
from test_queue import _ask, ran, submit  # noqa: F401  (ran is a fixture)


def folder(env, jid):
    return tc.id_dir(tc.jobs_dir(env.root), jid)


def wait_state(env, jid, state, seconds=20):
    deadline = time.time() + seconds
    while tc.chan_state(tc.jobs_dir(env.root), jid) != state and time.time() < deadline:
        time.sleep(0.1)
    assert tc.chan_state(tc.jobs_dir(env.root), jid) == state


# ----------------------------------------------------------------------- stop

def test_stop_queued_task_writes_stop_json_and_finishes_cancelled(env, ran):
    agent = make_agent(env)
    a, b = submit(env, n=2)
    r = _ask(agent, lambda: dc.stop_task(env.root, a, "not needed"))
    assert r["ok"] and r["was"] == "queued" and r["stop_marked"] is True
    f = folder(env, a)
    assert tc.read_json(os.path.join(f, tc.STOP_FILE))["reason"] == "not needed"   # DEV's incoming marker
    res = result(env, a)
    assert res["status"] == "cancelled" and res["finish_code"] == 130 and "not needed" in res["error"]["message"]
    assert tc.read_finished(f) == 130
    assert tc.read_json(os.path.join(f, tc.ERROR_FILE))["status"] == "cancelled"
    assert "CANCELLED before it started" in open(os.path.join(f, tc.LOG_FILE)).read()
    assert "FINISHED status=cancelled code=130" in open(os.path.join(f, tc.LOG_FILE)).read()
    agent.process_inbox()
    assert ran == [b]                                                  # the stopped task is never started


def test_stop_json_alone_keeps_the_queue_from_starting_it(env, ran):
    """Agent not answering pings (down, restarting): the incoming marker is enough."""
    a, b = submit(env, n=2)
    r = dc.stop_task(env.root, a, "dev says no", timeout=0.4)          # nobody answers
    assert r["ok"] is False and r["stop_marked"] is True and "stop.json" in r["note"]
    make_agent(env).process_inbox()
    assert ran == [b]
    res = result(env, a)
    assert res["status"] == "cancelled" and res["finish_code"] == 130
    assert sorted(os.listdir(folder(env, a))) == sorted(
        ["error.json", "finished", "log.log", "main.json", "result.json", "stop.json"])


def test_stop_finished_or_unknown_task_is_an_error(env, ran):
    agent = make_agent(env)
    (a,) = submit(env)
    agent.process_inbox()
    r = dc.stop_task(env.root, a, timeout=2)
    assert r["ok"] is False and "already finished" in r["error"] and r["stop_marked"] is False
    assert not os.path.exists(os.path.join(folder(env, a), tc.STOP_FILE))
    r = _ask(agent, lambda: dc.stop_task(env.root, 777))
    assert r["ok"] is False and "unknown task" in r["error"]
    sid = dc.schedule_add(env.root, "0 * * * *", "file.exists", {"path": str(env.files)})
    r = _ask(agent, lambda: dc.stop_task(env.root, sid))
    assert r["ok"] is False and "not running a task" in r["error"]


def test_stop_task_waiting_for_approval(env, agent):
    agent("--interval", "0.2")
    jid = dc.submit(env.root, "powershell.run", {"script": "Write-Output hi"})
    wait_state(env, jid, "awaiting_approval")
    r = dc.stop_task(env.root, jid, "wrong script")
    assert r["ok"] and r["stop_marked"]  # agent may act on stop.json before it reads the ping
    res = result(env, jid)
    assert res["status"] == "cancelled" and res["finish_code"] == 130
    assert "nothing waiting" in approve_cli(env, "approvals").stdout     # approval request was withdrawn
    assert approve_cli(env, "approve", str(jid), "--yes").returncode != 0


def test_stop_running_task_kills_it_and_the_queue_moves_on(env, agent):
    agent("--interval", "0.2")
    long_job = dc.submit(env.root, "file.wait", {"path": str(env.files / "never.csv"), "timeout_sec": 120})
    wait_state(env, long_job, "running")
    follow = dc.submit(env.root, "file.exists", {"path": str(env.files)})
    t0 = time.time()
    r = dc.stop_task(env.root, long_job, "taking too long")
    assert r["ok"] and r["was"] == "running"
    res = result(env, long_job, wait=20)
    assert res["status"] == "cancelled" and res["finish_code"] == 130 and time.time() - t0 < 15
    assert "taking too long" in res["error"]["message"] and "killed" in res["error"]["message"]
    log = open(os.path.join(folder(env, long_job), tc.LOG_FILE)).read()
    assert "STOP requested" in log and "FINISHED status=cancelled" in log   # logs and files stay as normal
    assert os.path.exists(os.path.join(folder(env, long_job), tc.STATE_FILE))
    assert result(env, follow)["status"] == "ok"                            # next task started normally
    st = dc.task_status(env.root, long_job)
    assert st["state"] == "finished" and st["result_status"] == "cancelled" and st["finish_code"] == 130


def test_stop_json_written_without_ping_kills_the_running_task(env, agent):
    agent("--interval", "0.2")
    jid = dc.submit(env.root, "file.wait", {"path": str(env.files / "never.csv"), "timeout_sec": 120})
    wait_state(env, jid, "running")
    tc.write_json_atomic(os.path.join(folder(env, jid), tc.STOP_FILE), {"reason": "via file only"})
    res = result(env, jid, wait=20)
    assert res["status"] == "cancelled" and "via file only" in res["error"]["message"]


# -------------------------------------------------------------------- timeouts

def test_waiting_longer_than_the_queue_limit_finishes_as_timeout(env, ran):
    agent = make_agent(env)
    old, fresh = submit(env, n=2)
    main = tc.id_file(tc.jobs_dir(env.root), old, tc.MAIN_FILE)
    job = tc.read_json(main)
    job["created_at"] = (datetime.now(timezone.utc) - timedelta(hours=7)).isoformat(timespec="seconds")
    tc.write_json_atomic(main, job)
    assert job["ttl_sec"] == 21600                                       # DEV default is 6 hours
    agent.process_inbox()
    assert ran == [fresh]                                                # the old one never ran
    res = result(env, old)
    assert res["status"] == "timeout" and res["finish_code"] == 124 and "queue" in res["error"]["message"]
    assert "TIMEOUT in queue" in open(os.path.join(folder(env, old), tc.LOG_FILE)).read()


def test_queue_limit_defaults_to_six_hours_and_job_ttl_overrides(env, ran):
    agent = make_agent(env)
    assert agent.queue_timeout == 6 * 3600 and agent.job_timeout == 600
    tc.ensure_layout(env.root)
    five_hours_ago = (datetime.now(timezone.utc) - timedelta(hours=5)).isoformat(timespec="seconds")
    # a hand-written job without ttl_sec uses the agent default (6 h): 5 h of waiting is fine
    tc.write_main(tc.jobs_dir(env.root), 50, {"id": 50, "op": "file.exists", "args": {"path": str(env.files)},
                                              "created_at": five_hours_ago})
    # with its own ttl_sec of one hour the same wait is too long
    tc.write_main(tc.jobs_dir(env.root), 51, {"id": 51, "op": "file.exists", "args": {"path": str(env.files)},
                                              "created_at": five_hours_ago, "ttl_sec": 3600})
    agent.process_inbox()
    assert ran == [50]
    assert result(env, 51)["status"] == "timeout"


def test_running_job_is_killed_after_its_timeout_with_process_tree(env, tmp_path, monkeypatch):
    fake = tmp_path / "agent_dir"
    fake.mkdir()
    pidfile = tmp_path / "child.pid"
    (fake / "talkdisk_ops.py").write_text(textwrap.dedent("""
        import subprocess, sys, time
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        open(%r, "w").write(str(child.pid))
        time.sleep(60)
    """ % str(pidfile)))
    monkeypatch.setattr(pa, "AGENT_DIR", str(fake))
    out = tmp_path / "out"
    out.mkdir()
    t0 = time.time()
    res = pa.run_op({"id": 1, "op": "file.exists", "args": {"path": "x"}, "timeout": 2}, env.root, outdir=str(out))
    assert res["status"] == "timeout" and time.time() - t0 < 15 and "killed after 2s" in res["error"]["message"]
    assert "TIMEOUT: still running after 2s" in (out / "log.log").read_text()
    pid = int(pidfile.read_text())
    deadline = time.time() + 5
    while time.time() < deadline:
        try:
            os.kill(pid, 0)
        except OSError:
            break
        time.sleep(0.1)
    with pytest.raises(OSError):
        os.kill(pid, 0)                                                  # the grandchild died with its parent
    assert pa.FINISH_CODE["timeout"] == 124


def test_default_run_timeout_is_ten_minutes_and_configurable():
    import inspect
    assert inspect.signature(pa.run_op).parameters["default_timeout"].default == 600
    assert pa.DEFAULT_TIMEOUT == 600 and pa.QUEUE_TIMEOUT == 21600
    cli = subprocess.run([sys.executable, os.path.join(os.path.dirname(pa.__file__), "prod_agent.py"), "--help"],
                         capture_output=True, text=True)
    assert "--job-timeout" in cli.stdout and "--queue-timeout" in cli.stdout


@pytest.mark.skipif(os.name == "nt", reason="sends SIGINT")
def test_ctrl_c_names_the_job_it_stops(env):
    import signal
    proc = subprocess.Popen([sys.executable, os.path.join(os.path.dirname(pa.__file__), "prod_agent.py"),
                             "--interval", "0.2", "--approval-dir", env.approval_dir],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=dict(os.environ))
    try:
        deadline = time.time() + 10
        while not tc.heartbeat_ids(env.root) and time.time() < deadline:
            time.sleep(0.05)
        jid = dc.submit(env.root, "file.wait", {"path": str(env.files / "never.csv"), "timeout_sec": 120})
        wait_state(env, jid, "running")
        proc.send_signal(signal.SIGINT)
        out, err = proc.communicate(timeout=15)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert proc.returncode == 130 and "Traceback" not in err
    assert "Ctrl+C: stopping job #%d (file.wait)" % jid in out
    assert "CTRL+C" in open(os.path.join(env.root, "agent.log"), encoding="utf-8").read()
