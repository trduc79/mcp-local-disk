import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest

import dev_client as dc
import prod_agent as pa
import talkdisk_common as tc
from conftest import SRC, read_log


def result(env, job_id, wait=20):
    res = dc.get_result(env.root, job_id, wait=wait, poll=0.1)
    assert res is not None, "no result for %s (state %s)" % (job_id, dc.job_state(env.root, job_id))
    return res


def write_raw_job(env, job_id, body):
    """Bypass dev-side validation, like a tampered or hand-written job file."""
    tc.ensure_layout(env.root)
    job = dict({"id": job_id, "created_at": tc.utcnow_iso(), "ttl_sec": 3600}, **body)
    tc.write_main(tc.jobs_dir(env.root), job_id, job)


def approve_cli(env, *args):
    return subprocess.run([sys.executable, os.path.join(SRC, "prod_agent.py"), "--approval-dir",
                           env.approval_dir, *args], capture_output=True, text=True, stdin=subprocess.DEVNULL)


# ----------------------------------------------------------- catalog over agent

def test_file_and_blob_ops_end_to_end(env, agent):
    (env.files / "x.csv").write_text("abc")
    (env.container / "b.txt").write_text("l1\nl2\n")
    agent()
    j1 = dc.submit(env.root, "file.list", {"path": str(env.files)})
    j2 = dc.submit(env.root, "blob.head", {"account": "acct1", "container": "raw", "name": "b.txt"})
    r1, r2 = result(env, j1), result(env, j2)
    assert r1["status"] == "ok" and r1["data"]["items"][0]["name"] == "x.csv"
    assert r2["status"] == "ok" and r2["data"]["lines"] == ["l1", "l2"]
    folder = tc.id_dir(tc.jobs_dir(env.root), j1)
    assert sorted(os.listdir(folder)) == ["finished", "log.log", "main.json", "result.json", "state.json"]
    assert tc.read_finished(folder) == 0 and r1["finish_code"] == 0 and r2["finish_code"] == 0
    assert "RUN op=file.list" in open(os.path.join(folder, "log.log")).read()


def test_freeform_kinds_are_gone(env, agent):
    agent()
    write_raw_job(env, 900, {"kind": "python", "code": "print(1)"})
    write_raw_job(env, 901, {"op": "cmd.run", "args": {"script": "dir"}})
    for jid in (900, 901):
        r = result(env, jid)
        assert r["status"] == "rejected" and "unknown operation" in r["error"]["message"]


def test_agent_revalidates_tampered_args(env, agent):
    agent()
    write_raw_job(env, 902, {"op": "sql.select", "args": {"host": "h", "query": "DELETE FROM t"}})
    write_raw_job(env, 903, {"op": "file.list", "args": {"path": "/etc"}})
    assert result(env, 902)["status"] == "rejected"
    assert "outside the allowed folders" in result(env, 903)["error"]["message"]


def test_allow_patterns(env, agent):
    agent("--allow", "file.*")
    j = dc.submit(env.root, "blob.list", {"account": "acct1", "container": "raw"})
    r = result(env, j)
    assert r["status"] == "rejected" and "not allowed on this agent" in r["error"]["message"]


def test_wait_not_met_status(env, agent):
    agent()
    j = dc.submit(env.root, "file.wait", {"path": str(env.files / "nope"), "timeout_sec": 1, "poll_sec": 1})
    r = result(env, j)
    assert r["status"] == "not_met" and r["data"]["found"] is False


def test_dev_rejects_bad_requests_before_submitting(env):
    with pytest.raises(ValueError):
        dc.submit(env.root, "sql.select", {"host": "h", "query": "UPDATE t SET a=1"})
    with pytest.raises(ValueError):
        dc.submit(env.root, "blob.head", {"account": "acct1", "container": "raw", "name": "x", "lines": 500})
    assert not os.path.exists(tc.jobs_dir(env.root))  # nothing was written


def test_dev_validation_without_prod_allowlists(env, monkeypatch):
    # On real DEV the allowlists are not set; everything else must still be checked.
    monkeypatch.delenv("TALKDISK_BLOB_ACCOUNTS")
    monkeypatch.delenv("TALKDISK_FILE_ROOTS")
    with pytest.raises(ValueError, match="lines"):
        dc.submit(env.root, "blob.head", {"account": "acct1", "container": "raw", "name": "x", "lines": 500})
    with pytest.raises(ValueError, match="not allowed"):
        dc.submit(env.root, "blob.show", {"account": "acct1", "container": "raw", "name": "a&b"})
    assert dc.submit(env.root, "file.exists", {"path": "D:\\landing\\x.csv"}) > 0


# ---------------------------------------------------------------- approvals

def test_powershell_waits_for_approval_then_runs(env, agent):
    agent()  # --approval manual is the default
    j = dc.submit(env.root, "powershell.run", {"script": "Write-Output 'approved run'"}, note="restart svc")
    import time
    for _ in range(100):
        if dc.job_state(env.root, j).startswith("awaiting_approval"):
            break
        time.sleep(0.1)
    assert dc.job_state(env.root, j).startswith("awaiting_approval")
    assert dc.get_result(env.root, j) is None
    listing = approve_cli(env, "approvals")
    assert "job-%d" % j in listing.stdout and "approved run" in listing.stdout  # reviewer sees script

    # DEV (or anyone with share access) swaps the script after the request: must have no effect.
    share_copy = tc.id_file(tc.jobs_dir(env.root), j, tc.MAIN_FILE)
    tampered = tc.read_json(share_copy)
    tampered["args"] = {"script": "Remove-Item C:\\ -Recurse"}
    tc.write_json_atomic(share_copy, tampered)
    # ...and tries to write an approval into the shared folder: also no effect.
    tc.write_json_atomic(os.path.join(env.root, "job-%d.decision.json" % j), {"approved": True})

    assert approve_cli(env, "approve", str(j)).returncode != 0  # non-interactive without --yes refuses
    out = approve_cli(env, "approve", str(j), "--yes")
    assert out.returncode == 0, out.stderr
    r = result(env, j)
    assert r["status"] == "ok" and "approved run" in r["data"]["stdout"]
    assert "Remove-Item" not in r["data"]["stdout"]
    assert r["approval"]["by"]
    log = read_log(env)
    assert "APPROVAL NEEDED id=%d" % j in log and "approved_by=" in log


def test_powershell_reject(env, agent):
    agent()
    j = dc.submit(env.root, "powershell.run", {"script": "Stop-Computer"})
    import time
    while not dc.job_state(env.root, j).startswith("awaiting_approval"):
        time.sleep(0.1)
    assert approve_cli(env, "reject", str(j), "--reason", "no reboots").returncode == 0
    r = result(env, j)
    assert r["status"] == "rejected" and "no reboots" in r["error"]["message"]


def test_approval_off_runs_directly(env, agent):
    agent("--approval", "off")
    j = dc.submit(env.root, "powershell.run", {"script": "Write-Output direct"})
    r = result(env, j)
    assert r["status"] == "ok" and "direct" in r["data"]["stdout"]


def test_extra_approval_ops(env, agent):
    (env.container / "f.csv").write_text("x")
    agent("--approval-ops", "blob.break_lease")
    j = dc.submit(env.root, "blob.break_lease", {"account": "acct1", "container": "raw", "name": "f.csv"})
    import time
    for _ in range(100):
        if dc.job_state(env.root, j).startswith("awaiting_approval"):
            break
        time.sleep(0.1)
    assert dc.job_state(env.root, j).startswith("awaiting_approval")


def test_approval_dir_must_not_be_on_share(env):
    with pytest.raises(SystemExit):
        pa.Approvals(os.path.join(env.root, "approvals"), env.root)


# ---------------------------------------------------------------- schedules

class Clock:
    def __init__(self, start):
        self.now = start

    def __call__(self, tz):
        return self.now


def make_agent(env, approval="manual"):
    tc.ensure_layout(env.root)
    return pa.Agent(env.root, ("*",), approval, (), pa.Approvals(env.approval_dir, env.root), 3600, 30)


def runs(env, sid):
    return dc.schedule_runs(env.root, sid, limit=100)


def test_schedule_fires_once_per_matching_minute(env, monkeypatch):
    (env.files / "a.csv").write_text("x")
    agent = make_agent(env)
    clock = Clock(datetime(2026, 12, 3, 10, 0, 5))
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "*/2 * * * *", "file.exists", {"path": str(env.files / "*.csv")})
    agent.process_schedules()                      # 10:00 registration minute: no run
    assert runs(env, sid) == []
    clock.now = datetime(2026, 12, 3, 10, 1, 0)    # not matching
    agent.process_schedules()
    assert runs(env, sid) == []
    clock.now = datetime(2026, 12, 3, 10, 2, 1)    # matching
    agent.process_schedules()
    clock.now = datetime(2026, 12, 3, 10, 2, 40)   # same minute again: no double fire
    agent.process_schedules()
    r = runs(env, sid)
    assert len(r) == 1 and r[0]["status"] == "ok" and r[0]["data"]["exists"] is True
    assert r[0]["scheduled_minute"] == "2026-12-03T10:02"
    state = [s for s in dc.schedule_list(env.root) if s["id"] == sid][0]
    assert state["status"] == "active" and state["run_count"] == 1
    assert state["next_run"].startswith("2026-12-03T10:04")


def test_schedule_rejected_when_invalid(env, monkeypatch):
    agent = make_agent(env)
    sid = dc.schedule_add(env.root, "0 * * * *", "file.exists", {"path": str(env.files)})
    path = tc.id_file(tc.schedules_dir(env.root), sid, tc.SCHEDULE_FILE)
    s = tc.read_json(path)
    s["args"] = {"path": "/etc/shadow"}
    tc.write_json_atomic(path, s)
    agent.process_schedules()
    st = [x for x in dc.schedule_list(env.root) if x["id"] == sid][0]
    assert st["status"] == "rejected" and "outside" in st["error"]


def test_schedule_too_long_rejected(env):
    agent = make_agent(env)
    sid = dc.schedule_add(env.root, "0 * * * *", "file.exists", {"path": str(env.files)}, days=60)
    agent.process_schedules()
    st = [x for x in dc.schedule_list(env.root) if x["id"] == sid][0]
    assert st["status"] == "rejected" and "30 days" in st["error"]


def test_schedule_expires_and_remove(env, monkeypatch):
    agent = make_agent(env)
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    path = tc.id_file(tc.schedules_dir(env.root), sid, tc.SCHEDULE_FILE)
    s = tc.read_json(path)
    s["until"] = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
    tc.write_json_atomic(path, s)
    agent.process_schedules()
    assert [x for x in dc.schedule_list(env.root) if x["id"] == sid][0]["status"] == "expired"
    assert dc.schedule_remove(env.root, sid)
    agent.process_schedules()
    st = [x for x in dc.schedule_list(env.root) if x["id"] == sid][0]
    assert st["status"] == "removed" and st["definition"] == "removed"


def test_powershell_schedule_needs_approval_and_reapproval_on_edit(env, monkeypatch):
    agent = make_agent(env)
    clock = Clock(datetime(2026, 12, 3, 10, 0, 5))
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "powershell.run", {"script": "Write-Output v1"})
    agent.process_schedules()
    clock.now = datetime(2026, 12, 3, 10, 1, 0)
    agent.process_schedules()
    assert runs(env, sid) == []
    st = [x for x in dc.schedule_list(env.root) if x["id"] == sid][0]
    assert st["status"] == "awaiting_approval" and "approve" in st["hint"]

    assert approve_cli(env, "approve", str(sid), "--yes").returncode == 0
    clock.now = datetime(2026, 12, 3, 10, 2, 0)
    agent.process_schedules()
    r = runs(env, sid)
    assert len(r) == 1 and "v1" in r[0]["data"]["stdout"] and r[0]["approval"]["by"]

    # Edit the script on the share: approval no longer applies.
    path = tc.id_file(tc.schedules_dir(env.root), sid, tc.MAIN_FILE)  # main.json holds op + args
    s = tc.read_json(path)
    s["args"]["script"] = "Write-Output v2-sneaky"
    tc.write_json_atomic(path, s)
    os.utime(path, (os.path.getmtime(path) + 5,) * 2)  # make sure the mtime changes
    clock.now = datetime(2026, 12, 3, 10, 3, 0)
    agent.process_schedules()
    assert len(runs(env, sid)) == 1  # did not run the edited script
    assert [x for x in dc.schedule_list(env.root) if x["id"] == sid][0]["status"] == "awaiting_approval"
    assert "v2-sneaky" in approve_cli(env, "approvals").stdout


def test_cli_schedule_add_rejects_bad_cron(env):
    out = subprocess.run([sys.executable, os.path.join(SRC, "dev_client.py"), "schedule", "add", "@daily",
                          "file.exists", "path=%s" % env.files], capture_output=True, text=True)
    assert out.returncode == 2 and "5 fields" in out.stderr


# ------------------------------------------------------- pausing schedules

def _sched(env, sid):
    return [x for x in dc.schedule_list(env.root) if x["id"] == sid][0]


def test_disable_until_enabled_skips_runs_and_does_not_catch_up(env, monkeypatch):
    agent = make_agent(env)
    clock = Clock(datetime(2026, 12, 3, 10, 0, 5))
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    agent.process_schedules()
    dc.schedule_disable(env.root, sid, reason="maintenance")
    for minute in (1, 2, 3):
        clock.now = datetime(2026, 12, 3, 10, minute, 1)
        agent.process_schedules()
    assert runs(env, sid) == []
    s = _sched(env, sid)
    assert s["disabled"] and s["disabled_until"] == "until enabled" and s["disabled_reason"] == "maintenance"
    assert dc.schedule_enable(env.root, sid) is True
    assert dc.schedule_enable(env.root, sid) is False
    clock.now = datetime(2026, 12, 3, 10, 4, 1)
    agent.process_schedules()
    assert [r["scheduled_minute"] for r in runs(env, sid)] == ["2026-12-03T10:04"]  # no backlog
    assert "disabled" not in _sched(env, sid) and _sched(env, sid)["status"] == "active"


def test_timed_disable_resumes_by_itself(env, monkeypatch):
    agent = make_agent(env)
    clock = Clock(datetime(2026, 12, 3, 10, 0, 5))
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    agent.process_schedules()
    ctl = dc.schedule_disable(env.root, sid, duration="1h")
    assert dc.schedule_pause_info(env.root, sid)["until"] == ctl["until"]
    clock.now = datetime(2026, 12, 3, 10, 1, 1)
    agent.process_schedules()
    assert runs(env, sid) == [] and _sched(env, sid)["status"] == "disabled"
    # elapsed pause: rewrite the switch so it ended a minute ago
    path = tc.id_file(tc.schedules_dir(env.root), sid, tc.CONTROL_FILE)
    c = tc.read_json(path)
    c["until"] = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat(timespec="seconds")
    tc.write_json_atomic(path, c)
    assert dc.schedule_pause_info(env.root, sid) is None
    clock.now = datetime(2026, 12, 3, 10, 2, 1)
    agent.process_schedules()
    assert len(runs(env, sid)) == 1 and _sched(env, sid)["status"] == "active"


def test_unreadable_control_file_fails_safe(env, monkeypatch):
    agent = make_agent(env)
    clock = Clock(datetime(2026, 12, 3, 10, 0, 5))
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    agent.process_schedules()
    with open(tc.id_file(tc.schedules_dir(env.root), sid, tc.CONTROL_FILE), "w") as fh:
        fh.write("{not json")
    clock.now = datetime(2026, 12, 3, 10, 1, 1)
    agent.process_schedules()
    assert runs(env, sid) == []


def test_disable_validation_and_remove_cleans_switch(env):
    sid = dc.schedule_add(env.root, "0 * * * *", "file.exists", {"path": str(env.files)})
    for kwargs in ({"duration": "soon"}, {"duration": "0m"}, {"duration": "1h", "until": "2030-01-01"},
                   {"until": "2000-01-01T00:00:00Z"}, {"duration": "999d"}, {"until": "garbage"}):
        with pytest.raises(ValueError):
            dc.schedule_disable(env.root, sid, **kwargs)
    with pytest.raises(ValueError):
        dc.schedule_disable(env.root, 99999, duration="1h")
    for text, secs in (("30m", 1800), ("1h", 3600), ("12h", 43200), ("3d", 259200), ("1d12h", 129600),
                       ("1 hour", 3600), ("2 days", 172800)):
        assert dc.parse_duration(text).total_seconds() == secs
    dc.schedule_disable(env.root, sid)
    assert dc.schedule_remove(env.root, sid)
    assert not os.path.exists(tc.id_file(tc.schedules_dir(env.root), sid, tc.CONTROL_FILE))


def _state(env, sid):
    return [s for s in dc.schedule_list(env.root) if s["id"] == sid][0]


def _tick_minutes(agent, clock, start, n):
    for i in range(1, n + 1):
        clock.now = start + timedelta(minutes=i, seconds=1)
        agent.process_schedules()


def test_schedule_max_runs_completes(env, monkeypatch):
    (env.files / "a.csv").write_text("x")
    agent = make_agent(env)
    start = datetime(2026, 12, 3, 10, 0, 5)
    clock = Clock(start)
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files / "*.csv")}, max_runs=2)
    agent.process_schedules()
    _tick_minutes(agent, clock, start, 5)
    st = _state(env, sid)
    assert len(runs(env, sid)) == 2 and st["status"] == "completed" and st["max_runs"] == 2
    assert st["next_run"] is None


def test_schedule_count_succeeded_only(env, monkeypatch):
    agent = make_agent(env)
    start = datetime(2026, 12, 3, 10, 0, 5)
    clock = Clock(start)
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    target = env.files / "ready.csv"
    sid = dc.schedule_add(env.root, "* * * * *", "file.wait",
                          {"path": str(target), "timeout_sec": 1, "poll_sec": 1},
                          max_runs=1, count_succeeded_only=True)
    agent.process_schedules()
    _tick_minutes(agent, clock, start, 2)          # file missing: runs end not_met, so they do not count
    st = _state(env, sid)
    assert st["status"] == "active" and st["run_count"] == 2 and st["succeeded_count"] == 0
    target.write_text("x")
    _tick_minutes(agent, clock, start + timedelta(minutes=2), 2)
    st = _state(env, sid)
    assert st["status"] == "completed" and st["succeeded_count"] == 1 and st["run_count"] == 3


def test_schedule_until_timestamp_and_validation(env):
    stop = (datetime.now(timezone.utc) + timedelta(hours=2)).replace(microsecond=0)
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)}, until=stop.isoformat())
    assert _state(env, sid)["until"] == stop.isoformat(timespec="seconds")
    import pytest
    with pytest.raises(ValueError):
        dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)}, until="2020-01-01T00:00:00")
    with pytest.raises(ValueError):
        dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)}, until="nonsense")
    with pytest.raises(ValueError):
        dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)}, max_runs=-1)


def test_next_run_is_set_for_a_new_schedule_and_again_after_resume(env, monkeypatch):
    agent = make_agent(env)
    clock = Clock(datetime(2026, 12, 3, 10, 0, 5))
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    agent.process_schedules()                                  # registered, no run yet
    assert _sched(env, sid)["next_run"].startswith("2026-12-03T10:01")
    dc.schedule_disable(env.root, sid)
    clock.now = datetime(2026, 12, 3, 10, 1, 1)
    agent.process_schedules()
    assert _sched(env, sid).get("next_run") is None            # paused: nothing is coming
    dc.schedule_enable(env.root, sid)
    clock.now = datetime(2026, 12, 3, 10, 1, 30)
    agent.process_schedules()
    assert _sched(env, sid)["next_run"] is not None            # resumed: shown at once, not after the next run


def test_scheduled_run_is_killed_at_its_timeout_and_ends_as_timeout(env, tmp_path, monkeypatch):
    import textwrap, time
    fake = tmp_path / "agent_dir"
    fake.mkdir()
    (fake / "talkdisk_ops.py").write_text("import time\ntime.sleep(60)\n")      # an operation that hangs
    monkeypatch.setattr(pa, "AGENT_DIR", str(fake))
    agent = make_agent(env)
    clock = Clock(datetime(2026, 12, 3, 10, 0, 5))
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)}, timeout=2)
    main = tc.id_file(tc.schedules_dir(env.root), sid, tc.MAIN_FILE)
    m = tc.read_json(main)
    m["timeout"] = 2                              # schedule_add keeps a floor; the agent honours whatever is on disk
    tc.write_json_atomic(main, m)
    agent.process_schedules()
    clock.now = datetime(2026, 12, 3, 10, 1, 1)
    t0 = time.time()
    agent.process_schedules()
    r = runs(env, sid)
    assert time.time() - t0 < 20 and len(r) == 1 and r[0]["status"] == "timeout"
    assert _state(env, sid)["last_status"] == "timeout"
    assert _sched(env, sid)["next_run"] is not None   # a killed run does not stop the schedule


def test_dashboard_retry_runs_a_failed_schedule_once_now(env, monkeypatch):
    import talkdisk_web as tw
    agent = make_agent(env)
    start = datetime(2026, 12, 3, 10, 0, 5)
    clock = Clock(start)
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "0 * * * *", "file.wait",
                          {"path": str(env.files / "never.csv"), "timeout_sec": 1, "poll_sec": 1})
    agent.process_schedules()
    with pytest.raises(tw.ScheduleConflict):                       # nothing has run yet: nothing to retry
        tw.schedule_signal(env.root, sid, False, "dev")
    clock.now = datetime(2026, 12, 3, 11, 0, 1)
    agent.process_schedules()                                      # the hourly run: file never arrives -> not ok
    assert len(runs(env, sid)) == 1 and runs(env, sid)[0]["status"] != "ok"
    tw.schedule_signal(env.root, sid, False, "prod")               # either dashboard writes the same marker
    clock.now = datetime(2026, 12, 3, 11, 5, 7)
    agent.process_schedules()
    assert len(runs(env, sid)) == 2
    assert not os.path.exists(tc.id_file(tc.schedules_dir(env.root), sid, tc.RETRY_FILE))   # consumed
    agent.process_schedules()
    assert len(runs(env, sid)) == 2                                # and it does not repeat
    dc.schedule_disable(env.root, sid)
    with pytest.raises(tw.ScheduleConflict):
        tw.schedule_signal(env.root, sid, False, "dev")


def test_dashboard_force_stop_only_for_a_running_schedule_run(env, monkeypatch):
    import talkdisk_web as tw
    agent = make_agent(env)
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    with pytest.raises(tw.ScheduleConflict):                       # idle: no stop button, and the API refuses too
        tw.schedule_signal(env.root, sid, True, "dev")
    ctl = pa.RunControl()
    agent._runs[sid] = ctl
    agent.current = {"id": sid, "op": "file.exists", "since": tc.utcnow_iso(), "schedule": True}
    agent.register()
    assert [s for s in tw.list_schedules(env.root) if s["id"] == sid][0]["running"] is True
    tw.schedule_signal(env.root, sid, True, "prod")
    agent.enforce_stop_files()
    assert ctl.event.is_set() and "dashboard" in ctl.reason
    assert not os.path.exists(tc.id_file(tc.schedules_dir(env.root), sid, tc.STOP_FILE))   # never hits a later run


def test_completed_schedule_rearm_runs_again(env, monkeypatch):
    agent = make_agent(env)
    start = datetime(2026, 12, 3, 10, 0, 5)
    clock = Clock(start)
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files / "*.csv")}, max_runs=1)
    agent.process_schedules()
    _tick_minutes(agent, clock, start, 3)
    assert _state(env, sid)["status"] == "completed" and len(runs(env, sid)) == 1
    tc.write_json_atomic(tc.id_file(tc.schedules_dir(env.root), sid, tc.REARM_FILE), {"id": sid})   # what the dashboard switch writes
    _tick_minutes(agent, clock, start + timedelta(minutes=3), 3)
    st = _state(env, sid)
    assert len(runs(env, sid)) == 2 and st["status"] == "completed" and st["run_count"] == 2   # a new window of 1 run


def test_deleted_schedule_can_be_restored(env, monkeypatch):
    agent = make_agent(env)
    start = datetime(2026, 12, 3, 10, 0, 5)
    clock = Clock(start)
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(clock))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files / "*.csv")}, note="keep me")
    agent.process_schedules()
    _tick_minutes(agent, clock, start, 2)
    assert dc.schedule_remove(env.root, sid)
    agent.process_schedules()
    assert _state(env, sid)["status"] == "removed"
    tc.restore_schedule(env.root, sid)
    with pytest.raises(ValueError):
        tc.restore_schedule(env.root, sid)                       # not deleted any more
    _tick_minutes(agent, clock, start + timedelta(minutes=2), 2)
    st = _state(env, sid)
    assert st["status"] == "active" and st["run_count"] >= 1
    main = tc.read_json(tc.id_file(tc.schedules_dir(env.root), sid, tc.MAIN_FILE))
    assert main["note"] == "keep me" and not os.path.exists(tc.id_file(tc.schedules_dir(env.root), sid, tc.DELETED_FILE))


def test_stats_survive_a_run_without_op(env):
    import talkdisk_metrics as tm
    db = os.path.join(env.root, "m.db")
    con = tm._db(db)
    con.execute("INSERT INTO schedule_runs (schedule_id, scheduled_minute, op, status) VALUES (1, '2026-12-03T10:00', NULL, 'cancelled')")
    con.commit(); con.close()
    assert "(unknown)" in tm.stats(db_path=db)["schedules"]
