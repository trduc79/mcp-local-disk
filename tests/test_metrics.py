import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime

import pytest

import dev_client as dc
import dev_responder as dr
import prod_agent as pa
import talkdisk_common as tc
import talkdisk_metrics as tm
import talkdisk_prod as tp
from conftest import REPO


def row(job_id):
    return tm.history(job_id=job_id)[0]


def test_job_lifecycle_is_recorded(env, agent):
    (env.files / "a.csv").write_text("x")
    agent()
    j = dc.submit(env.root, "file.list", {"path": str(env.files)}, note="audit test")
    assert dc.get_result(env.root, j, wait=20, poll=0.1)["status"] == "ok"
    r = row(j)
    assert r["op"] == "file.list" and r["entry_type"] == "job" and r["note"] == "audit test"
    assert r["submitted_by"] and r["dev_host"] and r["prod_host"] and r["agent_version"] == pa.AGENT_VERSION
    assert '"path"' in r["args_json"] and len(r["args_sha256"]) == 64
    for k in ("created_at", "picked_up_at", "started_at", "finished_at", "result_seen_at"):
        assert r[k], k
    assert r["created_at"] <= r["picked_up_at"] <= r["started_at"] <= r["finished_at"] <= r["result_seen_at"]
    assert r["status"] == "ok" and r["exit_code"] == 0 and r["result_rows"] == 1 and r["result_truncated"] == 0
    assert r["result_bytes"] > 0 and r["run_sec"] >= 0 and r["queue_wait_sec"] >= -2
    assert r["total_sec"] >= r["run_sec"] - 2 and r["end_to_end_sec"] >= 0


def test_rejected_and_failed_jobs_recorded(env, agent):
    agent()
    j = dc.submit(env.root, "blob.show", {"account": "acct1", "container": "raw", "name": "missing"})
    dc.get_result(env.root, j, wait=20, poll=0.1)
    r = row(j)
    assert r["status"] == "failed" and "BlobNotFound" in r["error"] and r["exit_code"] == 5


def test_approval_timing_recorded(env, agent):
    agent()
    j = dc.submit(env.root, "powershell.run", {"script": "Write-Output hi"})
    while not dc.job_state(env.root, j).startswith("awaiting_approval"):
        time.sleep(0.1)
    time.sleep(1.2)  # a measurable approval wait
    out = subprocess.run([sys.executable, os.path.join(REPO, "prod_agent.py"), "--approval-dir", env.approval_dir,
                          "approve", str(j), "--yes"], capture_output=True, text=True, stdin=subprocess.DEVNULL)
    assert out.returncode == 0, out.stderr
    assert dc.get_result(env.root, j, wait=20, poll=0.1)["status"] == "ok"
    r = row(j)
    assert r["approval_decision"] == "approved" and r["approved_by"]
    assert r["approval_requested_at"] <= r["approval_decided_at"] <= r["started_at"]
    assert r["approval_wait_sec"] >= 1


def test_schedule_runs_recorded(env, monkeypatch):
    (env.files / "a.csv").write_text("x")
    tc.ensure_layout(env.root)
    agent = pa.Agent(env.root, ("*",), "manual", (), pa.Approvals(env.approval_dir, env.root), 3600, 30)
    clock = {"now": datetime(2026, 12, 3, 10, 0, 5)}
    monkeypatch.setattr(pa.Agent, "_now", staticmethod(lambda tz: clock["now"]))
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files / "*.csv")})
    agent.process_schedules()
    for m in (1, 2):
        clock["now"] = datetime(2026, 12, 3, 10, m, 0)
        agent.process_schedules()
    assert tm.sync(env.root)["schedule_runs"] == 2
    assert tm.sync(env.root)["schedule_runs"] == 0  # idempotent
    r = row(sid)
    assert r["entry_type"] == "schedule" and r["cron"] == "* * * * *" and r["op"] == "schedule:file.exists"
    s = tm.stats()["schedules"]["file.exists"]
    assert s["runs"] == 2 and s["success_rate"] == 1.0


def test_prod_requests_recorded(env):
    import threading
    stop = threading.Event()
    threading.Thread(target=dr.serve_forever, args=(env.root, 0.1, None, stop), daemon=True).start()
    try:
        tp.kv_set("k", 1)
    finally:
        stop.set()
    con = sqlite3.connect(tc.resolve_db())
    kind, key, status, rsec = con.execute("SELECT kind, key, status, response_sec FROM prod_requests").fetchone()
    assert (kind, key, status) == ("kv_set", "k", "ok") and rsec is not None


def test_old_database_is_migrated(env):
    path = tc.resolve_db()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    con = sqlite3.connect(path)
    con.execute("CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, note TEXT, "
                "submitted_by TEXT, created_at TEXT)")
    con.execute("INSERT INTO jobs(kind, note, submitted_by, created_at) VALUES ('cmd', '', 'u', '2026-12-01T00:00:00+00:00')")
    con.commit()
    con.close()
    j = dc.submit(env.root, "file.exists", {"path": str(env.files)})
    assert j == 2
    cols = {r[1] for r in sqlite3.connect(path).execute("PRAGMA table_info(jobs)")}
    assert {name for name, _ in tc.JOB_COLUMNS} <= cols


def test_clock_skew_estimate_and_correction(env):
    hb = os.path.join(env.root, "agent.heartbeat")
    now = time.time()
    prod_clock = datetime.fromtimestamp(now + 30, tz=__import__("datetime").timezone.utc)  # prod 30 s ahead
    with open(hb, "w") as fh:
        fh.write(prod_clock.isoformat(timespec="seconds") + " prodhost\n")
    os.utime(hb, (now, now))
    skew = tm.estimate_clock_skew(env.root)
    assert 29 <= skew <= 31
    # created on dev at T, picked up on prod 2 s later -> prod stamp says T+32
    assert tm._sec("2026-12-03T10:00:00+00:00", "2026-12-03T10:00:32+00:00", skew) == pytest.approx(2, abs=1)


def test_stats_percentiles(env):
    con = tm._db()
    for i, (status, run) in enumerate([("ok", 1.0), ("ok", 2.0), ("ok", 3.0), ("failed", 10.0)]):
        con.execute("INSERT INTO jobs(kind, entry_type, status, run_sec, queue_wait_sec, created_at) "
                    "VALUES ('sql.select','job',?,?,0.5,'2026-12-03T00:00:00+00:00')", (status, run))
    con.execute("INSERT INTO jobs(kind, entry_type, created_at) VALUES ('sql.select','job','2026-12-03T00:00:00+00:00')")
    con.close()
    s = tm.stats(op="sql.select")["operations"]["sql.select"]
    assert s["count"] == 5 and s["statuses"] == {"ok": 3, "failed": 1, "pending": 1}
    assert s["success_rate"] == 0.75 and s["run_sec"]["p50"] == 2.5 and s["run_sec"]["max"] == 10.0


def test_cli_history_and_stats(env, agent):
    agent()
    j = dc.submit(env.root, "file.exists", {"path": str(env.files)})
    dc.get_result(env.root, j, wait=20, poll=0.1)
    out = subprocess.run([sys.executable, os.path.join(REPO, "dev_client.py"), "stats"], capture_output=True, text=True)
    assert out.returncode == 0 and '"file.exists"' in out.stdout
    out = subprocess.run([sys.executable, os.path.join(REPO, "dev_client.py"), "history", "--id", str(j)],
                         capture_output=True, text=True)
    assert '"picked_up_at"' in out.stdout and '"status": "ok"' in out.stdout
