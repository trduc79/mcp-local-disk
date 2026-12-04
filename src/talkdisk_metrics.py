"""DEV side: audit and performance metrics in the local jobs DB (<project>/.talkdisk/jobs.db).

PROD never touches this database (SQLite is unsafe over the share). Instead PROD
stamps timings into every result file, and DEV copies them in with sync():

  jobs            one row per job / schedule: who, what (exact args + sha256),
                  created -> picked up -> approval -> started -> finished -> seen,
                  status, rows returned, result size, durations
  schedule_runs   one row per scheduled run
  prod_requests   one row per PROD -> DEV request (ask / kv_*), with answer time

sync() runs every few seconds inside the MCP server, after each result is read,
and on demand (`src/dev_client.py sync`). Results are deleted from the share after a
day, so something must sync at least daily; the MCP server does while it runs.

Clock note: created_at / result_seen_at use the DEV clock, prod timestamps the
PROD clock. clock_skew_sec (PROD minus DEV) is estimated from the agent
heartbeat file and used to correct cross-machine durations (+/- ~1-2 s).
"""

import hashlib
import json
import os
import socket
import sqlite3
from datetime import datetime, timezone

import talkdisk_common as tc


def _db(db_path=None):
    path = tc.resolve_db(db_path)
    con = tc._connect(path, "jobs")
    con.execute("""CREATE TABLE IF NOT EXISTS schedule_runs (
        schedule_id INTEGER, scheduled_minute TEXT, op TEXT, status TEXT, exit_code INTEGER,
        started_at TEXT, finished_at TEXT, run_sec REAL, result_rows INTEGER, result_truncated INTEGER,
        result_bytes INTEGER, error TEXT, prod_host TEXT, agent_version TEXT, approved_by TEXT,
        seen_at TEXT, PRIMARY KEY (schedule_id, scheduled_minute))""")
    con.execute("""CREATE TABLE IF NOT EXISTS prod_requests (
        id INTEGER PRIMARY KEY, kind TEXT, key TEXT, question TEXT, job_id INTEGER, prod_host TEXT,
        submitted_by TEXT, created_at TEXT, answered_at TEXT, answered_by TEXT, status TEXT,
        error TEXT, response_sec REAL)""")
    return con


def args_fingerprint(op, args):
    text = json.dumps({"op": op, "args": args}, sort_keys=True, ensure_ascii=False)
    return text, hashlib.sha256(text.encode("utf-8")).hexdigest()


def submission_columns(entry_type, op, args, timeout=None, ttl=None, cron=None):
    """Audit columns stored when DEV creates a job or schedule."""
    text, digest = args_fingerprint(op, args)
    return {"entry_type": entry_type, "args_json": text, "args_sha256": digest,
            "dev_host": socket.gethostname(), "timeout_sec": timeout, "ttl_sec": ttl, "cron": cron}


def _ts(v):
    if not v:
        return None
    try:
        return tc.parse_iso(v)
    except ValueError:
        return None


def _sec(a, b, shift=0.0):
    """Seconds from a to b, where b is shifted by -shift (PROD -> DEV clock)."""
    a, b = _ts(a), _ts(b)
    if a is None or b is None:
        return None
    return round((b - a).total_seconds() - shift, 3)


def estimate_clock_skew(root):
    """PROD clock minus DEV clock, from the heartbeat's content vs its mtime."""
    try:
        text, mtime = tc.read_latest_heartbeat(root)
        ts = _ts(text.split(" ", 1)[0])
    except (OSError, IndexError):
        return None
    if ts is None or abs(datetime.now(timezone.utc).timestamp() - mtime) > 120:
        return None  # stale heartbeat: no reliable estimate
    return round(ts.timestamp() - mtime, 1)


def _result_rows(data):
    if not isinstance(data, dict):
        return None, None
    for key in ("row_count", "count", "lines_returned", "match_count"):
        if isinstance(data.get(key), int):
            return data[key], int(bool(data.get("truncated")))
    if isinstance(data.get("rows"), list):
        return len(data["rows"]), int(bool(data.get("truncated")))
    if isinstance(data.get("items"), list):
        return len(data["items"]), int(bool(data.get("truncated")))
    if "bytes_returned" in data:
        return None, int(bool(data.get("truncated")))
    return None, None


def _error_text(res):
    err = res.get("error")
    if isinstance(err, dict):
        return (err.get("message") or json.dumps(err))[:2000]
    if err:
        return str(err)[:2000]
    return (res.get("error_text") or "")[:2000] or None


def ingest_result(con, res, size, skew, created_at=None):
    """Write one job result (jobs/<id>/result.json) into the jobs row. Returns the column dict applied."""
    job_id = res.get("id")
    if job_id is None:
        return None
    approval = res.get("approval") or {}
    rows, truncated = _result_rows(res.get("data"))
    shift = skew or 0.0
    cols = {
        "picked_up_at": res.get("picked_up_at"),
        "approval_requested_at": approval.get("requested_at"),
        "approval_decided_at": approval.get("at"),
        "approval_decision": approval.get("decision"),
        "approved_by": approval.get("by"),
        "started_at": res.get("started_at"),
        "finished_at": res.get("finished_at") or res.get("result_written_at"),
        "result_seen_at": tc.utcnow_iso(),
        "status": res.get("status"),
        "exit_code": res.get("exit_code"),
        "error": _error_text(res),
        "prod_host": res.get("host"),
        "agent_version": res.get("agent_version"),
        "result_rows": rows,
        "result_truncated": truncated,
        "result_bytes": size,
        "clock_skew_sec": skew,
        "approval_wait_sec": _sec(approval.get("requested_at"), approval.get("at")),
        "run_sec": res.get("duration_sec") if res.get("duration_sec") is not None
        else _sec(res.get("started_at"), res.get("finished_at")),
    }
    con.execute("INSERT OR IGNORE INTO jobs(id) VALUES (?)", (job_id,))
    if created_at is None:
        row = con.execute("SELECT created_at FROM jobs WHERE id=?", (job_id,)).fetchone()
        created_at = row[0] if row else None
    cols["queue_wait_sec"] = _sec(created_at, cols["picked_up_at"], shift)
    cols["total_sec"] = _sec(created_at, cols["finished_at"], shift)
    cols["end_to_end_sec"] = _sec(created_at, cols["result_seen_at"])
    con.execute("UPDATE jobs SET %s WHERE id=?" % ", ".join("%s=?" % k for k in cols),
                tuple(cols.values()) + (job_id,))
    return cols


def sync(root, db_path=None):
    """Copy new results (jobs and schedule runs) from the share into the DB."""
    root = tc.resolve_root(root)
    skew = estimate_clock_skew(root)
    con = _db(db_path)
    counts = {"jobs": 0, "schedule_runs": 0, "clock_skew_sec": skew}
    try:
        seen = {r[0] for r in con.execute("SELECT id FROM jobs WHERE result_seen_at IS NOT NULL")}
        jobs = tc.jobs_dir(root)
        for jid in tc.list_ids(jobs):
            if jid in seen:
                continue
            if tc.read_finished(tc.id_dir(jobs, jid)) is None:
                continue  # not finished yet; result.json may be incomplete
            path = tc.id_file(jobs, jid, tc.RESULT_FILE)
            try:
                res = tc.read_json(path)
                size = os.path.getsize(path)
            except (OSError, ValueError):
                continue
            con.execute("BEGIN IMMEDIATE")
            try:
                ingest_result(con, res, size, skew)
                con.execute("COMMIT")
                counts["jobs"] += 1
            except BaseException:
                con.execute("ROLLBACK")
                raise
        sdir = tc.schedules_dir(root)
        have = {(r[0], r[1]) for r in con.execute("SELECT schedule_id, scheduled_minute FROM schedule_runs")}
        for sid in tc.list_ids(sdir):
            d = os.path.join(tc.id_dir(sdir, sid), "runs")
            for name in sorted(os.listdir(d)) if os.path.isdir(d) else []:
                if tc.read_finished(os.path.join(d, name)) is None:
                    continue  # a run folder that is still running (or not a run folder)
                path = os.path.join(d, name, tc.RESULT_FILE)
                try:
                    res = tc.read_json(path)
                    size = os.path.getsize(path)
                except (OSError, ValueError):
                    continue
                key = (res.get("schedule_id"), res.get("scheduled_minute"))
                if key in have or None in key:
                    continue
                rows, truncated = _result_rows(res.get("data"))
                con.execute(
                    "INSERT OR IGNORE INTO schedule_runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (key[0], key[1], res.get("op"), res.get("status"), res.get("exit_code"),
                     res.get("started_at"), res.get("finished_at"), res.get("duration_sec"), rows, truncated,
                     size, _error_text(res), res.get("host"), res.get("agent_version"),
                     (res.get("approval") or {}).get("by"), tc.utcnow_iso()))
                counts["schedule_runs"] += 1
    finally:
        con.close()
    return counts


def record_prod_request(req, resp, db_path=None):
    """Called by the DEV responder when it answers / expires a PROD request."""
    p = req.get("payload") or {}
    con = _db(db_path)
    try:
        con.execute("INSERT OR REPLACE INTO prod_requests VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", (
            req.get("id"), req.get("kind"), p.get("key") or p.get("prefix"),
            (p.get("question") or "")[:2000] or None, req.get("job_id"), req.get("host"),
            req.get("submitted_by"), req.get("created_at"), resp.get("answered_at"), resp.get("answered_by"),
            resp.get("status"), resp.get("error"), _sec(req.get("created_at"), resp.get("answered_at"))))
    finally:
        con.close()


# ------------------------------------------------------------------ reporting

def _pct(values, q):
    v = sorted(x for x in values if x is not None)
    if not v:
        return None
    k = (len(v) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(v) - 1)
    return round(v[lo] + (v[hi] - v[lo]) * (k - lo), 3)


def stats(db_path=None, since=None, op=None):
    """Per-operation counts, success rate and timing percentiles."""
    con = _db(db_path)
    try:
        q = ("SELECT kind, status, queue_wait_sec, approval_wait_sec, run_sec, total_sec, result_rows, "
             "result_bytes, result_truncated FROM jobs WHERE entry_type='job'")
        params = []
        if since:
            q += " AND created_at >= ?"
            params.append(since)
        if op:
            q += " AND kind = ?"
            params.append(op)
        rows = con.execute(q, params).fetchall()
        sched = con.execute("SELECT op, status, run_sec FROM schedule_runs" +
                            (" WHERE started_at >= ?" if since else ""), [since] if since else []).fetchall()
    finally:
        con.close()
    by_op = {}
    for kind, status, qw, aw, run, total, nrows, nbytes, trunc in rows:
        by_op.setdefault(kind or "(unknown)", []).append((status, qw, aw, run, total, nrows, nbytes, trunc))
    out = {"since": since, "operations": {}, "schedules": {}}
    for kind, items in sorted(by_op.items()):
        done = [i for i in items if i[0] is not None]
        statuses = {}
        for i in items:
            statuses[i[0] or "pending"] = statuses.get(i[0] or "pending", 0) + 1
        out["operations"][kind] = {
            "count": len(items),
            "statuses": statuses,
            "success_rate": round(sum(1 for i in done if i[0] == "ok") / len(done), 3) if done else None,
            "queue_wait_sec": {"p50": _pct([i[1] for i in done], .5), "p95": _pct([i[1] for i in done], .95)},
            "approval_wait_sec": {"p50": _pct([i[2] for i in done], .5), "max": _pct([i[2] for i in done], 1)},
            "run_sec": {"p50": _pct([i[3] for i in done], .5), "p95": _pct([i[3] for i in done], .95),
                        "max": _pct([i[3] for i in done], 1)},
            "total_sec": {"p50": _pct([i[4] for i in done], .5), "p95": _pct([i[4] for i in done], .95)},
            "rows_p50": _pct([i[5] for i in done], .5),
            "result_bytes_max": _pct([i[6] for i in done], 1),
            "truncated": sum(1 for i in done if i[7]),
        }
    by_sched = {}
    for sop, status, run in sched:
        by_sched.setdefault(sop or "(unknown)", []).append((status, run))   # a closed orphan run may carry no op
    for sop, items in sorted(by_sched.items()):
        out["schedules"][sop] = {"runs": len(items),
                                 "success_rate": round(sum(1 for s, _ in items if s == "ok") / len(items), 3),
                                 "run_sec_p50": _pct([r for _, r in items], .5),
                                 "run_sec_p95": _pct([r for _, r in items], .95)}
    return out


def history(db_path=None, limit=20, op=None, job_id=None):
    con = _db(db_path)
    con.row_factory = sqlite3.Row
    try:
        q = "SELECT * FROM jobs"
        params = []
        if job_id is not None:
            q += " WHERE id = ?"
            params.append(int(job_id))
        elif op:
            q += " WHERE kind = ?"
            params.append(op)
        q += " ORDER BY id DESC LIMIT ?"
        params.append(int(limit))
        out = []
        for r in con.execute(q, params):
            d = dict(r)
            d["op"] = d.pop("kind")
            if d.get("entry_type") == "schedule" and d.get("status") is None:
                # A schedule has no result of its own: show its latest run (status, duration, error) and run count.
                last = con.execute("SELECT status, run_sec, error, result_rows, finished_at FROM schedule_runs "
                                   "WHERE schedule_id=? ORDER BY scheduled_minute DESC LIMIT 1",
                                   (d["id"],)).fetchone()
                n = con.execute("SELECT COUNT(*) FROM schedule_runs WHERE schedule_id=?", (d["id"],)).fetchone()[0]
                d["runs"] = n
                if last:
                    d["status"], d["run_sec"], d["error"], d["result_rows"], d["finished_at"] = last
            if d.get("args_json") and len(d["args_json"]) > 500 and job_id is None:
                d["args_json"] = d["args_json"][:500] + "...(truncated; use --id for the full row)"
            out.append({k: v for k, v in d.items() if v is not None})
        return out
    finally:
        con.close()
