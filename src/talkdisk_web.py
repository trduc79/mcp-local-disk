"""Read-only web dashboard for the bridge, for DEV and for PROD. Standard library only (no pip packages,
no CDN: it works on an offline PROD).

    python src/talkdisk_web.py dev            # http://127.0.0.1:8765  (jobs, stats, history, requests from prod, kv)
    python src/talkdisk_web.py prod           # http://127.0.0.1:8766  (agent, queue, approvals, schedules, log, config)
    python src/talkdisk_web.py prod --port 9000 --root \\\\tsclient\\Z\\talkdisk

Design rules:
  * READ-ONLY, with ONE exception: the DEV dashboard has a "Deploy" tab that queues a signed `agent.update`
    (same as scripts/update_prod.sh). Prod still verifies the signature, so the web port is not a way around a
    gate. The POST needs the per-run page token, a same-origin Origin and an allowed Host. Stop-agent on DEV and
    approve / reject on PROD (the "Approvals" tab, same decision file as the CLI) are the other writes, plus job
    stop and the Schedules tab actions (on / off, delete, stop, retry) on both; promote stays in the CLI / MCP tools.
  * Binds to 127.0.0.1 only and rejects other Host headers (DNS rebinding). --bind-all exists but is not advised.
  * Result DATA is never served: only status, timings and sizes. Job text coming from the share (arguments,
    logs) is rendered as text, never as HTML.
"""

import argparse
import getpass
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import threading
import time
import webbrowser
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import talkdisk_common as tc
import talkdisk_sql

DEFAULT_PORTS = {"dev": 8765, "prod": 8766}
MAX_JOBS = 100
MAX_RESULT_READ = 2_000_000          # do not parse a bigger result.json just to show its status
TEXT_CAP = 4000                      # arguments / scripts are cut to this many characters in lists and details
LOG_TAIL_BYTES = 64_000
ALLOWED_HOSTS = {"127.0.0.1", "localhost", "[::1]"}


# ------------------------------------------------------------------ small helpers

def _read_json(path):
    try:
        return tc.read_json(path)
    except (OSError, ValueError):
        return None


def _age(iso):
    try:
        return round((datetime.now(timezone.utc) - tc.parse_iso(iso)).total_seconds(), 1)
    except (TypeError, ValueError):
        return None


def _cap(value, n=TEXT_CAP):
    if isinstance(value, str) and len(value) > n:
        return value[:n] + "...(cut, %d chars)" % len(value)
    return value


def _cap_args(args):
    return {k: _cap(v) for k, v in (args or {}).items()} if isinstance(args, dict) else args


def _tail_file(path, max_bytes=LOG_TAIL_BYTES, lines=200):
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - max_bytes))
            data = fh.read().decode("utf-8", errors="replace")
    except OSError:
        return []
    return data.splitlines()[-lines:]


def _rows_of(result):
    try:
        import talkdisk_metrics
        return talkdisk_metrics._result_rows(result.get("data"))
    except Exception:  # noqa: BLE001 - cosmetic only
        return (None, None)


# ------------------------------------------------------------------ reading the shared folder

def heartbeat(root):
    try:
        ts, _, rest = tc.read_latest_heartbeat(root)[0].strip().partition(" ")
    except OSError:
        return {"alive": False, "heartbeat": None}
    words = rest.split()
    layout = 1
    for w in words[1:]:
        if w.startswith("layout="):
            layout = int(w[7:]) if w[7:].isdigit() else 1
    age = _age(ts)
    return {"alive": age is not None and age < tc.agent_fresh_sec(), "heartbeat": ts, "age_sec": age,
            "host": words[0] if words else "", "layout": layout,
            "layout_ok": layout == tc.LAYOUT_VERSION}


_finished_cache = {}                 # (folder) -> summary of a finished job (a finished job never changes)
_cache_lock = threading.Lock()


def _job_summary(base, jid):
    folder = tc.id_dir(base, jid)
    state = tc.chan_state(base, jid)
    with _cache_lock:
        if state == "finished" and folder in _finished_cache:
            return _finished_cache[folder]
    main = _read_json(os.path.join(folder, tc.MAIN_FILE)) \
        or _read_json(os.path.join(folder, tc.PREPARING_FILE)) or {}   # preparing: DEV is still building the payload
    st = tc.read_state(base, jid) or {}
    item = {"id": jid, "state": state, "op": main.get("op"), "note": main.get("note"),
            "by": main.get("submitted_by"), "created_at": main.get("created_at"),
            "queue": (_read_json(os.path.join(folder, tc.QUEUE_FILE)) or {}).get("queue") or main.get("queue"),
            "picked_up_at": st.get("picked_up_at"),
            "stopping": os.path.exists(os.path.join(folder, tc.STOP_FILE))}
    if state == "finished":
        item["finish_code"] = tc.read_finished(folder)
        rpath = os.path.join(folder, tc.RESULT_FILE)
        try:
            small = os.path.getsize(rpath) <= MAX_RESULT_READ
        except OSError:
            small = False
        res = _read_json(rpath) if small else None
        if res:
            rows, trunc = _rows_of(res)
            item.update(status=res.get("status"), duration_sec=res.get("duration_sec"),
                        started_at=res.get("started_at"), finished_at=res.get("finished_at"),
                        rows=rows, truncated=trunc, result_bytes=os.path.getsize(rpath),
                        host=res.get("host"), approved_by=(res.get("approval") or {}).get("by"))
        else:
            item["status"] = "failed" if item["finish_code"] else "ok"
        with _cache_lock:
            _finished_cache[folder] = item
            if len(_finished_cache) > 2000:
                _finished_cache.clear()
    return item


def list_jobs(root, limit=MAX_JOBS):
    base = tc.jobs_dir(root)
    return [_job_summary(base, i) for i in reversed(tc.list_ids(base)[-int(limit):])]


def job_detail(root, jid):
    base = tc.jobs_dir(root)
    folder = tc.id_dir(base, jid)
    if not os.path.isdir(folder):
        return None
    main = _read_json(os.path.join(folder, tc.MAIN_FILE)) or {}
    out = _job_summary(base, jid)
    out = dict(out, args=_cap_args(main.get("args")), timeout=main.get("timeout"), ttl=main.get("ttl_sec"),
               log=tc.tail_log(folder, 200), error=_read_json(os.path.join(folder, tc.ERROR_FILE)),
               stop=_read_json(os.path.join(folder, tc.STOP_FILE)))
    res = _read_json(os.path.join(folder, tc.RESULT_FILE)) if out["state"] == "finished" else None
    if res:  # everything except the data itself
        out["result_meta"] = {k: v for k, v in res.items() if k not in ("data", "stdout", "stderr")
                              and not isinstance(v, (dict, list))}
    return out


_run_cache = {}                      # run folder -> summary of a FINISHED schedule run (it never changes again)
_rows_cache = {}


def _run_summary(rdir, n):
    folder = os.path.join(rdir, n)
    with _cache_lock:
        if folder in _run_cache:
            return _run_cache[folder]
    res = _read_json(os.path.join(folder, tc.RESULT_FILE))
    code = tc.read_finished(folder)
    item = {"run": n, "status": (res or {}).get("status", "running" if code is None else "failed"),
            "duration_sec": (res or {}).get("duration_sec"), "finish_code": code}
    if code is not None:
        with _cache_lock:
            if len(_run_cache) > 5000:
                _run_cache.clear()
            _run_cache[folder] = item
    return item


def _run_rows(folder):
    """Row count of a run's result: read once for a finished run (result.json can be big, the share slow)."""
    if folder in _rows_cache:
        return _rows_cache[folder]
    res = _read_json(os.path.join(folder, tc.RESULT_FILE))
    rows = _rows_of(res)[0] if res else None
    if res and len(_rows_cache) < 20000:
        _rows_cache[folder] = rows
    return rows


def _run_detail_path(sid, run):
    return os.path.join(local_dir(), "sched_runs", "%s_%s.json" % (int(sid), run))


def list_schedules(root, only=None, alive_agents=None):
    """All schedules, or just `only` (one id): reading one schedule is a handful of share reads, all of them a lot."""
    sdir = tc.schedules_dir(root)
    out = []
    if alive_agents is None:
        alive_agents = [a for a in tc.list_agents(root) if a.get("alive")]
    for sid in ([only] if only is not None else tc.list_ids(sdir)):
        folder = tc.id_dir(sdir, sid)
        main = _read_json(os.path.join(folder, tc.MAIN_FILE))
        when = _read_json(os.path.join(folder, tc.SCHEDULE_FILE)) or {}
        state = _read_json(os.path.join(folder, tc.STATE_FILE)) or {}
        if main is None and not state:
            continue
        deleted = main is None   # definition gone; state.json and runs/ linger (deleted.json = copy for Restore)
        main = main or {"op": state.get("op")}
        when = when or {"cron": state.get("cron"), "tz": state.get("tz")}
        ctl = _read_json(os.path.join(folder, tc.CONTROL_FILE)) or {}
        paused = bool(ctl.get("disabled"))
        if paused and ctl.get("until"):
            try:
                paused = tc.parse_iso(ctl["until"]) > datetime.now(timezone.utc)
            except ValueError:
                pass
        running = any((a.get("running") or {}).get("schedule") and (a.get("running") or {}).get("id") == sid
                      for a in alive_agents)
        runs = []
        rdir = os.path.join(folder, "runs")
        names = sorted(n for n in os.listdir(rdir) if os.path.isdir(os.path.join(rdir, n)))[-5:] \
            if os.path.isdir(rdir) else []
        for n in reversed(names):
            runs.append(_run_summary(rdir, n))
        out.append({"id": sid, "op": main.get("op"), "args": _cap_args(main.get("args")), "note": main.get("note"), "timeout": main.get("timeout"),
                    "cron": when.get("cron"), "tz": when.get("tz"), "until": when.get("until"),
                    "status": "removed" if deleted else state.get("status", "pending"), "deleted": deleted,
                    "restorable": deleted and os.path.exists(os.path.join(folder, tc.DELETED_FILE)),
                    "next_run": None if paused or deleted else state.get("next_run"),
                    "last_run_at": state.get("last_run_at"), "last_status": state.get("last_status"),
                    "run_count": state.get("run_count"), "last_error": state.get("last_error"),
                    "running": running, "paused": paused, "paused_until": ctl.get("until") if paused else None,
                    "paused_reason": ctl.get("reason") if paused else None, "runs": runs})
    out.sort(key=lambda x: x["deleted"])      # deleted ones last (stable: ids stay ascending inside each group)
    return out


_RUN_RE = re.compile(r"^[0-9A-Za-z]{1,32}$")
MAX_RUNS_LISTED = 100


def schedule_detail(root, sid, run=None, sched=None):
    """One schedule: its input (op + args) and its runs; with `run`, one run's log, error and result metadata.
    Like job_detail, the result DATA (and stdout/stderr) is never returned, only facts about it."""
    if sched is None:
        sched = next(iter(list_schedules(root, only=sid)), None)
    if sched is None:
        return None
    rdir = os.path.join(tc.id_dir(tc.schedules_dir(root), sid), "runs")
    if run is not None:
        folder = os.path.join(rdir, run)
        if not _RUN_RE.match(run) or not os.path.isdir(folder):
            return None
        cached = _read_json(_run_detail_path(sid, run))      # finished runs are stored locally after the first view
        if cached:
            return cached
        res = _read_json(os.path.join(folder, tc.RESULT_FILE))
        code = tc.read_finished(folder)
        out = {"schedule": sid, "run": run, "op": sched["op"], "finish_code": code,
               "status": (res or {}).get("status", "running" if code is None else "failed"),
               "log": tc.tail_log(folder, 200), "error": _read_json(os.path.join(folder, tc.ERROR_FILE))}
        if res:
            out["result_meta"] = {k: v for k, v in res.items() if k not in ("data", "stdout", "stderr")
                                  and not isinstance(v, (dict, list))}
            out["rows"], out["truncated"] = _rows_of(res)
        if code is not None:
            os.makedirs(os.path.dirname(_run_detail_path(sid, run)), exist_ok=True)
            tc.write_json_atomic(_run_detail_path(sid, run), out)
        return out
    names = sorted(n for n in os.listdir(rdir) if os.path.isdir(os.path.join(rdir, n))) if os.path.isdir(rdir) else []
    runs = []
    for n in reversed(names[-MAX_RUNS_LISTED:]):
        runs.append(dict(_run_summary(rdir, n), rows=_run_rows(os.path.join(rdir, n))))
    return dict(sched, runs=runs, runs_total=len(names))


def list_prod_requests(root, limit=50):
    """Requests PROD sent to DEV (ask / kv_*), newest first."""
    base = tc.to_dev_dir(root)
    out = []
    for rid in reversed(tc.list_ids(base)[-int(limit):]):
        req = _read_json(tc.id_file(base, rid, tc.MAIN_FILE)) or {}
        p = req.get("payload") or {}
        res = _read_json(tc.id_file(base, rid, tc.RESULT_FILE)) or {}
        out.append({"id": rid, "kind": req.get("kind"), "state": tc.chan_state(base, rid),
                    "job_id": req.get("job_id"), "host": req.get("host"), "by": req.get("submitted_by"),
                    "created_at": req.get("created_at"), "question": _cap(p.get("question"), 500),
                    "key": p.get("key") or p.get("prefix"), "status": res.get("status"),
                    "answered_by": res.get("answered_by")})
    return out


def overview(root, role, snap=None):
    """`snap` (PROD): the agent's local snapshot. Nothing is then read from the shared folder."""
    if snap:
        counts, jobs, scheds = snap["counts"], snap["jobs"], snap["schedules"]
        last_error, agent, alive = snap["last_error"], snap["heartbeat"], snap["agents"]["alive"]
        waiting = len([r for r in snap["prod_requests"][:30] if r["state"] == "queued"])
    else:
        counts, jobs, scheds = tc.count_states(tc.jobs_dir(root)), list_jobs(root), list_schedules(root)
        last_error, agent = _read_json(os.path.join(root, "agent.last_error.json")), heartbeat(root)
        alive = agents_info(root)["alive"]
        waiting = len([r for r in list_prod_requests(root, 30) if r["state"] == "queued"])
    running = [j for j in jobs if j["state"] == "running"]
    fin = [j for j in jobs if j["state"] == "finished"]
    by_status = {}
    for j in fin:
        by_status[j.get("status") or "unknown"] = by_status.get(j.get("status") or "unknown", 0) + 1
    info = {"role": role, "root": root, "now": tc.utcnow_iso(), "host": socket.gethostname(),
            "agent": agent, "agents_alive": alive, "counts": counts, "running": running,
            "recent_by_status": by_status, "schedules": len([s for s in scheds if not s.get("deleted")]),
            "schedules_paused": len([s for s in scheds if s["paused"] and not s.get("deleted")]),
            "schedules_failing": len([s for s in scheds if s.get("last_error") and not s.get("deleted")]),
            "last_agent_error": last_error, "prod_requests_waiting": waiting,
            "data_source": ("local snapshot written by the agent, %ss old%s" % (snap["age_sec"], "  (STALE: the agent has not refreshed it, is the share slow?)" if (snap["age_sec"] or 0) > SNAPSHOT_MAX_AGE else "") if snap["age_sec"] is not None else "no snapshot yet: waiting for the agent") if snap
            else "live read of the shared folder (slow on PROD)"}
    try:
        import talkdisk_update
        info["installed"] = talkdisk_update.installed_info(tc.PROJECT_DIR)
    except Exception:  # noqa: BLE001
        pass
    try:
        import prod_agent
        info["code_version"] = prod_agent.AGENT_VERSION
    except Exception:  # noqa: BLE001
        pass
    du = shutil.disk_usage(tc.PROJECT_DIR)
    info["disk"] = {"free_gb": round(du.free / 1e9, 1), "total_gb": round(du.total / 1e9, 1)}
    info["python"] = sys.version.split()[0]
    return info


def agents_info(root):
    """Agents registered in agents/ (more than one alive = duplicates). Read-only; no paths or environment."""
    keep = ("instance", "pid", "host", "user", "agent_version", "started_at", "heartbeat", "age_sec", "alive",
            "status", "stop_mode", "stopping", "running")
    ags = [{k: a.get(k) for k in keep} for a in tc.list_agents(root)]
    return {"agents": ags, "alive": len([a for a in ags if a["alive"]])}


# ------------------------------------------------------------------ PROD local snapshot
# On PROD the shared folder is DEV's disk seen through RDP: every read crosses the network, and the dashboard
# showed whatever DEV's copy said. So the AGENT (which polls the share anyway) writes a snapshot to PROD's own
# disk, and the PROD dashboard reads only that. Finished jobs also get a detail file, written once.

SNAPSHOT_FILE = "snapshot.json"
SNAPSHOT_MAX_AGE = 30                # older than this (agent stopped?) -> the dashboard reads the share instead
DETAIL_KEEP_SEC = 3 * 86400


def local_dir():
    return os.path.join(tc.data_dir(), "web")


def build_snapshot(root):
    base = tc.jobs_dir(root)
    return {"at": tc.utcnow_iso(), "counts": tc.count_states(base), "jobs": list_jobs(root),
            "schedules": list_schedules(root), "agents": agents_info(root), "heartbeat": heartbeat(root),
            "last_error": _read_json(os.path.join(root, "agent.last_error.json")),
            "prod_requests": list_prod_requests(root, 50),
            "agent_log": _tail_file(os.path.join(root, "agent.log"))}


def _detail_path(jid):
    return os.path.join(local_dir(), "jobs", "%08d.json" % int(jid))


def write_snapshot(root):
    """Agent side. One pass over the share, then everything is written locally."""
    snap = build_snapshot(root)
    for j in snap["jobs"]:
        if j["state"] == "finished" and not os.path.exists(_detail_path(j["id"])):
            d = job_detail(root, j["id"])
            if d:
                os.makedirs(os.path.dirname(_detail_path(j["id"])), exist_ok=True)
                tc.write_json_atomic(_detail_path(j["id"]), d)
    os.makedirs(local_dir(), exist_ok=True)
    tc.write_json_atomic(os.path.join(local_dir(), SNAPSHOT_FILE), snap)   # last: readers see a full set
    jdir = os.path.join(local_dir(), "jobs")
    cutoff = time.time() - DETAIL_KEEP_SEC
    for n in os.listdir(jdir) if os.path.isdir(jdir) else []:
        try:
            if os.path.getmtime(os.path.join(jdir, n)) < cutoff:
                os.remove(os.path.join(jdir, n))
        except OSError:
            pass
    return snap


def read_snapshot(max_age=SNAPSHOT_MAX_AGE):
    """Dashboard side: the agent's snapshot with `age_sec`, or None when absent (or older than `max_age`, if given)."""
    snap = _read_json(os.path.join(local_dir(), SNAPSHOT_FILE))
    age = _age(snap.get("at")) if snap else None
    if age is None or (max_age is not None and age > max_age):
        return None
    snap["age_sec"] = age
    return snap


def prod_snapshot():
    """What the PROD dashboard shows: the agent's local snapshot however old (a slow share makes the agent's pass
    slow, and falling back to live share reads then made every page load slow too). Before the agent has written
    its first snapshot: an empty one."""
    snap = read_snapshot(max_age=None)
    if snap:
        return snap
    return {"at": None, "age_sec": None, "counts": {"queued": 0, "running": 0, "awaiting_approval": 0, "finished": 0},
            "jobs": [], "schedules": [], "agents": {"agents": [], "alive": 0},
            "heartbeat": {"alive": False, "heartbeat": None},
            "last_error": None, "prod_requests": [], "agent_log": []}


def dismiss_agent_error(root):
    """Clear the 'Last agent error' banner: the record is renamed to agent.last_error.dismissed.json (kept for
    audit, overwritten by the next dismissal). A new error makes the agent write agent.last_error.json again."""
    src = os.path.join(root, "agent.last_error.json")
    try:
        os.replace(src, os.path.join(root, "agent.last_error.dismissed.json"))
    except FileNotFoundError:
        pass
    path = os.path.join(local_dir(), SNAPSHOT_FILE)      # PROD reads the local snapshot: clear it there too
    snap = _read_json(path)
    if snap:
        snap["last_error"] = None
        tc.write_json_atomic(path, snap)


def refresh_snapshot_schedules(root, sid=None):
    """After a schedule change from the PROD dashboard: re-read ONLY the changed schedule (not the whole share) into
    the local snapshot now, so the tab shows it at once instead of up to one snapshot interval later."""
    path = os.path.join(local_dir(), SNAPSHOT_FILE)
    snap = _read_json(path)
    if not snap:
        return
    if sid is None:
        snap["schedules"] = list_schedules(root)
    else:
        alive = [a for a in (snap.get("agents") or {}).get("agents", []) if a.get("alive")]
        new = list_schedules(root, only=sid, alive_agents=alive)
        old = snap.get("schedules") or []
        if not new:
            snap["schedules"] = [x for x in old if x["id"] != sid]
        elif any(x["id"] == sid for x in old):
            snap["schedules"] = [new[0] if x["id"] == sid else x for x in old]
        else:
            snap["schedules"] = sorted(old + new, key=lambda x: (x["deleted"], x["id"]))
    tc.write_json_atomic(path, snap)


def snapshot_loop(root, interval=5.0):
    """Thread body for the PROD agent."""
    while True:
        try:
            write_snapshot(root)
        except Exception:  # noqa: BLE001 - a share blip: keep the previous snapshot, try again
            pass
        time.sleep(interval)


# ------------------------------------------------------------------ DEV only

def dev_stats(since=None):
    import talkdisk_metrics
    return talkdisk_metrics.stats(since=since)


def dev_history(limit=50, op=None):
    import talkdisk_metrics
    rows = talkdisk_metrics.history(limit=limit, op=op)
    keep = ("id", "op", "status", "note", "submitted_by", "created_at", "queue_wait_sec", "approval_wait_sec",
            "run_sec", "total_sec", "result_rows", "result_truncated", "approved_by", "approval_decision", "error", "runs")
    return [{k: _cap(r.get(k), 300) for k in keep if k in r} for r in rows]


def dev_kv():
    import dev_responder
    return [{"key": i["key"], "updated_at": i["updated_at"], "updated_by": i["updated_by"],
             "size": len(json.dumps(i["value"], ensure_ascii=False))}   # keys and sizes only, not the values
            for i in dev_responder.kv_list()["items"]]


def dev_asks(root):
    import dev_responder
    return dev_responder.list_asks(root)


def deploy_info(root):
    """What the Deploy tab shows: local code version, whether the signing key exists, prod agent state."""
    import talkdisk_update
    info = {"agent": heartbeat(root), "installed_local": talkdisk_update.installed_info(tc.PROJECT_DIR)}
    try:
        info["local_version"] = talkdisk_update._agent_version(tc.PROJECT_DIR)
    except Exception:  # noqa: BLE001
        info["local_version"] = None
    try:
        talkdisk_update.load_key()
        info["key_ok"] = True
    except Exception as exc:  # noqa: BLE001 - the text names the env var, never the value
        info["key_ok"] = False
        info["key_error"] = str(exc)
    return info


def deploy(root, force=False, note="", on_done=None):
    """Reserve the agent.update job (visible at once as `preparing`), then build + sign + queue it in the background
    (dev_client.update_prod). Returns the job id right away; a failed build ends the job as failed with the reason."""
    import dev_client
    import talkdisk_update
    talkdisk_update.load_key()   # no signing key: fail now instead of leaving a job that can never be built
    note = _cap(str(note or ""), 200)
    job_id = dev_client.reserve_update(root, force=bool(force), note=note)

    def work():
        try:
            dev_client.update_prod(root, force=bool(force), note=note, job_id=job_id)
        except Exception:  # noqa: BLE001 - update_prod already recorded the failure on the job
            pass
        finally:
            if on_done:
                on_done()
    threading.Thread(target=work, name="deploy-%d" % job_id, daemon=True).start()
    return {"ok": True, "job_id": job_id, "preparing": True}


# ------------------------------------------------------------------ PROD only

def prod_approvals(approval_dir):
    path = os.path.abspath(os.path.expanduser(approval_dir))
    out = []
    if not os.path.isdir(path):
        return {"dir": path, "pending": out, "exists": False}
    for n in sorted(os.listdir(path)):
        if not n.endswith(".request.json"):
            continue
        key = n[: -len(".request.json")]
        if os.path.exists(os.path.join(path, "%s.decision.json" % key)):
            continue
        req = _read_json(os.path.join(path, n))
        if req:
            req = dict(req, args=_cap_args(req.get("args")),
                       cli="python src/prod_agent.py approve %s" % req.get("id"))
            out.append(req)
    archived = []
    adir = os.path.join(path, "archive")
    if os.path.isdir(adir):
        for n in sorted(os.listdir(adir))[-30:]:
            if ".decision." in n:
                d = _read_json(os.path.join(adir, n)) or {}
                archived.append({"key": d.get("key"), "approved": d.get("approved"), "by": d.get("by"),
                                 "at": d.get("at"), "reason": d.get("reason")})
    return {"dir": path, "pending": out, "exists": True, "decided": list(reversed(archived))}


def decide_approval(approval_dir, key, approved, reason=""):
    """Write the same decision file as `prod_agent.py approve|reject` (the agent binds it to the request hash)."""
    path = os.path.abspath(os.path.expanduser(approval_dir))
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", key or ""):
        raise ValueError("bad key")
    req = _read_json(os.path.join(path, "%s.request.json" % key))
    if req is None:
        raise ValueError("no pending approval %s" % key)
    dpath = os.path.join(path, "%s.decision.json" % key)
    if os.path.exists(dpath):
        raise ValueError("%s already decided" % key)
    d = {"key": key, "approved": bool(approved), "reason": reason, "hash": req["hash"],
         "by": "%s@%s (web)" % (getpass.getuser(), socket.gethostname()), "at": tc.utcnow_iso()}
    tc.write_json_atomic(dpath, d)
    return d


def prod_config(root):
    import talkdisk_ops
    cfg = {"ops": sorted(talkdisk_ops.OPS)}
    names = ("TALKDISK_ROOT", "TALKDISK_FILE_ROOTS", "TALKDISK_BLOB_ACCOUNTS", "TALKDISK_UPDATE_KEY")
    try:
        import talkdisk_sql
        talkdisk_sql.load_env_file()
        cfg["sql_hosts"] = sorted(talkdisk_sql.configured_hosts())
    except Exception:  # noqa: BLE001
        cfg["sql_hosts"] = None
    cfg["env_set"] = {n: bool(os.environ.get(n)) for n in names}       # set / not set: never the values
    cfg["env_file"] = os.path.exists(os.path.join(tc.PROJECT_DIR, ".env"))
    cfg["packages"] = {}
    for mod in ("pyodbc", "pyarrow", "deltalake"):
        try:
            __import__(mod)
            cfg["packages"][mod] = True
        except Exception:  # noqa: BLE001
            cfg["packages"][mod] = False
    cfg["tools"] = {t: bool(shutil.which(t)) for t in ("az", "databricks", "pwsh", "powershell")}
    return cfg


# ------------------------------------------------------------------ HTTP

class Dashboard(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128   # default backlog is 5: a burst of polls (tabs, drawer, retries) could be refused

    def handle_error(self, request, client_address):   # a browser that closed the tab mid-reply is not an error
        if isinstance(sys.exc_info()[1], (ConnectionError, TimeoutError)):
            return
        super().handle_error(request, client_address)

    def __init__(self, addr, role, root, approval_dir):
        super().__init__(addr, Handler)
        self.role, self.root, self.approval_dir = role, root, approval_dir
        self.token = secrets.token_urlsafe(24)       # page token: a cross-site form cannot know it
        self.deploy_lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    server_version = "talkdisk-web"

    def log_message(self, fmt, *args):   # quiet: the dashboard polls every few seconds
        pass

    def _send(self, code, body, ctype):
        data = body if isinstance(body, bytes) else body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'")
        self.end_headers()
        self.wfile.write(data)

    def _json(self, obj, code=200):
        self._send(code, json.dumps(obj, ensure_ascii=False, default=str), "application/json; charset=utf-8")

    def do_GET(self):
        host = re.sub(r":\d+$", "", self.headers.get("Host") or "")
        if not self.server.bind_all and host not in ALLOWED_HOSTS:
            return self._json({"error": "bad host"}, 403)
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        s = self.server
        try:
            if url.path in ("/", "/index.html"):
                return self._send(200, PAGE.replace("__ROLE__", s.role).replace("__TOKEN__", s.token),
                                  "text/html; charset=utf-8")
            if not url.path.startswith("/api/"):
                return self._json({"error": "not found"}, 404)
            name = url.path[5:]
            snap = prod_snapshot() if s.role == "prod" else None      # PROD: local data only, never the share
            if name == "overview":
                return self._json(overview(s.root, s.role, snap))
            if name == "jobs":
                n = min(int(q.get("limit", MAX_JOBS)), 500)
                return self._json(snap["jobs"][:n] if snap else list_jobs(s.root, n))
            if name == "job":
                jid = int(q["id"])
                d = _read_json(_detail_path(jid)) if snap else None    # finished jobs: stored locally
                d = d or job_detail(s.root, jid)       # only a job not stored yet (still running) goes to the share
                return self._json(d if d else {"error": "unknown job"}, 200 if d else 404)
            if name == "schedule":   # detail is read from the share on demand (like a job not yet stored locally)
                sid = int(q["id"])
                mine = next((x for x in snap["schedules"] if x["id"] == sid), None) if snap else None
                d = schedule_detail(s.root, sid, q.get("run"), mine)
                return self._json(d if d else {"error": "unknown schedule or run"}, 200 if d else 404)
            if name == "schedules":
                return self._json(snap["schedules"] if snap else list_schedules(s.root))
            if name == "prod_requests":
                return self._json(snap["prod_requests"] if snap else list_prod_requests(s.root))
            if name == "agents":
                return self._json(snap["agents"] if snap else agents_info(s.root))
            if name == "agent_log":
                return self._json({"lines": snap["agent_log"] if snap else _tail_file(os.path.join(s.root, "agent.log"))})
            if s.role == "dev":
                if name == "stats":
                    return self._json(dev_stats(q.get("since")))
                if name == "history":
                    return self._json(dev_history(min(int(q.get("limit", 50)), 500), q.get("op")))
                if name == "kv":
                    return self._json(dev_kv())
                if name == "asks":
                    return self._json(dev_asks(s.root))
                if name == "deploy":
                    return self._json(deploy_info(s.root))
            if s.role == "prod":
                if name == "approvals":
                    return self._json(prod_approvals(s.approval_dir))
                if name == "config":
                    return self._json(prod_config(s.root))
            return self._json({"error": "not found"}, 404)
        except (KeyError, ValueError):
            return self._json({"error": "bad request"}, 400)
        except Exception as exc:  # noqa: BLE001 - a share blip must not kill the dashboard
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)


def _schedule_exists(root, sid):
    sdir = tc.schedules_dir(root)
    return all(os.path.exists(tc.id_file(sdir, sid, n)) for n in (tc.MAIN_FILE, tc.SCHEDULE_FILE))


def schedule_set_paused(root, sid, paused, role):
    """Pause (until enabled) or enable a schedule: the same control file `dev_client schedule disable/enable` uses.
    Lives here (not dev_client) because the PROD dashboard has no dev_client; both see the same share."""
    if not _schedule_exists(root, sid):
        raise ValueError("schedule %s not found" % sid)
    path = tc.id_file(tc.schedules_dir(root), sid, tc.CONTROL_FILE)
    if not paused:
        st = _read_json(tc.id_file(tc.schedules_dir(root), sid, tc.STATE_FILE)) or {}
        if st.get("status") == "completed":     # reached max_runs: no next run left, so it must not start over
            raise ValueError("schedule %s is completed (reached its run limit) and has no next run; "
                             "add a new schedule instead" % sid)
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        return
    tc.write_json_atomic(path, {"id": int(sid), "disabled": True, "until": None,
                                "set_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                                "set_by": getpass.getuser(), "reason": "paused from %s dashboard" % role})


class ScheduleConflict(Exception):
    """The schedule is not in a state where the action makes sense (HTTP 409)."""


def job_stop(root, jid, role):
    """Stop a waiting or running job by writing jobs/<id>/stop.json (what `dev_client stop_task` writes first):
    the queue never starts it and a running one is killed within a second; it ends as cancelled, logs kept."""
    base = tc.jobs_dir(root)
    if not os.path.exists(tc.id_file(base, jid, tc.MAIN_FILE)):
        raise ValueError("job %s not found" % jid)
    if tc.read_finished(tc.id_dir(base, jid)) is not None:
        raise ScheduleConflict("job %s already finished" % jid)
    tc.write_json_atomic(tc.id_file(base, jid, tc.STOP_FILE), {
        "id": int(jid), "reason": "stopped from the %s dashboard" % role, "by": getpass.getuser(),
        "at": tc.utcnow_iso()})
    return {"id": int(jid), "action": "stop"}


def job_rerun(root, jid):
    """Queue a new job from a finished one (same op and arguments). DEV dashboard only: job ids and the audit
    columns come from DEV's database, so jobs are only ever created on DEV. A script op that needs approval
    asks for it on PROD again."""
    import dev_client
    base = tc.jobs_dir(root)
    if tc.read_finished(tc.id_dir(base, jid)) is None:
        raise ScheduleConflict("job %s has not finished yet" % jid)
    new_id, op, _ = dev_client.retry_job(root, jid, note="rerun of %d (dashboard)" % jid)
    return {"id": new_id, "op": op, "rerun_of": int(jid)}


def schedule_force_stop(root, sid, run, role):
    """Force stop one run. If an agent is running the schedule, same as Stop (marker; the agent kills the process
    tree). If none is (the agent crashed or was restarted mid-run, so the run folder says "running" forever), close
    the orphaned run here: result cancelled, finished marker 130, exactly what the agent writes when it stops one."""
    s = next((x for x in list_schedules(root) if x["id"] == sid), None)
    if s is None:
        raise ValueError("schedule %s not found" % sid)
    if s["running"]:
        return schedule_signal(root, sid, True, role)
    folder = os.path.join(tc.id_dir(tc.schedules_dir(root), sid), "runs", run)
    if not _RUN_RE.match(run) or not os.path.isdir(folder):
        raise ValueError("run %r of schedule %s not found" % (run, sid))
    if tc.read_finished(folder) is not None:
        raise ScheduleConflict("that run already finished")
    msg = "force stopped from the %s dashboard: no agent was running it (agent crashed or restarted)" % role
    res = {"status": "cancelled", "op": s["op"], "exit_code": None, "error": {"message": msg}, "schedule_id": sid,
           "scheduled_minute": run, "finished_at": tc.utcnow_iso()}
    tc.write_json_atomic(os.path.join(folder, tc.ERROR_FILE), {"status": "cancelled", "exit_code": None, "error": msg})
    tc.write_json_atomic(os.path.join(folder, tc.RESULT_FILE), res)
    tc.log_line(folder, "FORCE STOPPED: " + msg)
    tc.write_finished(folder, 130)
    return {"id": sid, "run": run, "action": "force_stop", "closed_orphan": True}


def schedule_signal(root, sid, stop, role):
    """Force stop the run that is going now (stop=True) or queue one extra run now (stop=False) by dropping a
    marker file in the schedule's folder; the PROD agent acts on it within a second or two. Only offered when it
    makes sense: stop needs a running run, retry needs an idle, active, enabled schedule whose last run failed."""
    s = next((x for x in list_schedules(root) if x["id"] == sid), None)
    if s is None:
        raise ValueError("schedule %s not found" % sid)
    who = "%s dashboard (%s)" % (role, getpass.getuser())
    if stop:
        if not s["running"]:
            raise ScheduleConflict("no agent is running schedule %s right now (a leftover run? use Force stop to close it)" % sid)
        tc.write_json_atomic(tc.id_file(tc.schedules_dir(root), sid, tc.STOP_FILE),
                             {"reason": "force stopped from the dashboard", "by": who, "at": tc.utcnow_iso()})
        return {"id": sid, "action": "stop"}
    if s["running"]:
        raise ScheduleConflict("schedule %s is running; stop it first" % sid)
    if s["paused"] or s["status"] != "active":
        raise ScheduleConflict("schedule %s is %s: enable it before retrying" % (sid, "paused" if s["paused"] else s["status"]))
    if not s["runs"] or s["runs"][0]["status"] == "ok":
        raise ScheduleConflict("the last run of schedule %s did not fail" % sid)
    tc.write_json_atomic(tc.id_file(tc.schedules_dir(root), sid, tc.RETRY_FILE),
                         {"by": who, "at": tc.utcnow_iso()})
    return {"id": sid, "action": "retry"}


def schedule_remove(root, sid):
    """Delete a schedule (definition first: the agent sees it vanish), keeping a copy to restore. True if it existed."""
    return tc.remove_schedule(root, sid)


def _post_denied(handler):
    """None when the POST is allowed; otherwise why not: host allowed, Origin (when sent) is this very server,
    token matches (the token is new on every server start, so a page left open across a restart is refused)."""
    srv = handler.server
    host_hdr = handler.headers.get("Host") or ""
    if not srv.bind_all and re.sub(r":\d+$", "", host_hdr) not in ALLOWED_HOSTS:
        return "host not allowed"
    origin = handler.headers.get("Origin")
    if origin is not None and origin != "http://%s" % host_hdr:
        return "origin mismatch"
    if not secrets.compare_digest(handler.headers.get("X-Talkdisk-Token") or "", srv.token):
        return "page expired (server restarted): reload the page and try again"
    return None


def _do_post(self):
    s = self.server
    url = urlparse(self.path)
    try:   # always consume the body first: answering without reading it can reset the client's connection
        n = max(0, int(self.headers.get("Content-Length") or 0))
    except ValueError:
        n = 0
    raw = self.rfile.read(min(n, 10_000))
    allowed = {"dev": ("/api/update", "/api/stop_agent", "/api/schedule_pause", "/api/schedule_delete", "/api/schedule_restore", "/api/dismiss_error",
                      "/api/schedule_stop", "/api/schedule_retry", "/api/job_stop", "/api/job_rerun"), "prod": ("/api/approve", "/api/reject", "/api/schedule_pause", "/api/schedule_delete", "/api/schedule_restore", "/api/dismiss_error",
                       "/api/schedule_stop", "/api/schedule_retry", "/api/job_stop")}[s.role] \
        if s.role in ("dev", "prod") else ()
    if url.path not in allowed:
        return self._json({"error": "not implemented"}, 501)
    denied = _post_denied(self)
    if denied:
        return self._json({"error": "forbidden: " + denied}, 403)
    try:
        body = json.loads(raw or b"{}")
        if not isinstance(body, dict):
            raise ValueError
    except ValueError:
        return self._json({"error": "bad request"}, 400)
    if url.path in ("/api/approve", "/api/reject"):
        try:
            return self._json(dict(ok=True, **decide_approval(s.approval_dir, str(body.get("key") or ""),
                                                              url.path == "/api/approve",
                                                              str(body.get("reason") or "")[:500])))
        except ValueError as exc:
            return self._json({"error": str(exc)}, 400)
        except OSError as exc:
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    if url.path == "/api/schedule_pause":
        try:   # writes only the schedule's pause switch (control file), same as `dev_client schedule disable/enable`
            sid = int(body.get("id"))
            schedule_set_paused(s.root, sid, bool(body.get("paused")), s.role)
            refresh_snapshot_schedules(s.root, sid)
            return self._json({"ok": True, "id": sid, "paused": bool(body.get("paused"))})
        except (ValueError, TypeError) as exc:
            return self._json({"error": str(exc)}, 400)
        except OSError as exc:
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    if url.path in ("/api/job_stop", "/api/job_rerun"):
        try:
            jid = int(body.get("id"))
            if url.path == "/api/job_stop":
                return self._json(dict(ok=True, **job_stop(s.root, jid, s.role)))
            return self._json(dict(ok=True, **job_rerun(s.root, jid)))
        except ScheduleConflict as exc:
            return self._json({"error": str(exc)}, 409)
        except (ValueError, TypeError, RuntimeError) as exc:
            return self._json({"error": str(exc)}, 400)
        except OSError as exc:
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    if url.path in ("/api/schedule_stop", "/api/schedule_retry"):
        try:
            if url.path == "/api/schedule_stop" and body.get("force"):
                out = schedule_force_stop(s.root, int(body.get("id")), str(body.get("run") or ""), s.role)
            else:
                out = schedule_signal(s.root, int(body.get("id")), url.path == "/api/schedule_stop", s.role)
            refresh_snapshot_schedules(s.root, int(body.get("id")))
            return self._json(dict(ok=True, **out))
        except ScheduleConflict as exc:
            return self._json({"error": str(exc)}, 409)
        except (ValueError, TypeError) as exc:
            return self._json({"error": str(exc)}, 400)
        except OSError as exc:
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    if url.path == "/api/dismiss_error":
        try:
            dismiss_agent_error(s.root)
            return self._json({"ok": True})
        except OSError as exc:
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    if url.path == "/api/schedule_restore":
        try:   # puts the saved definition back (same id); the agent starts it afresh within seconds
            sid = int(body.get("id"))
            until = tc.restore_schedule(s.root, sid)
            refresh_snapshot_schedules(s.root, sid)
            return self._json({"ok": True, "id": sid, "until": until})
        except (ValueError, TypeError) as exc:
            return self._json({"error": str(exc)}, 400)
        except OSError as exc:
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    if url.path == "/api/schedule_delete":
        try:   # same as `dev_client schedule remove`: the agent sees the definition vanish
            sid = int(body.get("id"))
            if not schedule_remove(s.root, sid):
                return self._json({"error": "schedule %s not found" % sid}, 404)
            refresh_snapshot_schedules(s.root, sid)
            return self._json({"ok": True, "id": sid})
        except (ValueError, TypeError) as exc:
            return self._json({"error": str(exc)}, 400)
        except OSError as exc:
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    if url.path == "/api/stop_agent":
        try:   # writes agents/<instance>.stop.json only; the agent itself does the stopping
            tc.request_agent_stop(s.root, str(body.get("instance") or ""), "now" if body.get("now") else "graceful",
                                  "dashboard")
            return self._json({"ok": True, "instance": body.get("instance"), "mode": "now" if body.get("now") else "graceful"})
        except ValueError as exc:
            return self._json({"error": str(exc)}, 400)
        except OSError as exc:
            return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    if not s.deploy_lock.acquire(blocking=False):
        return self._json({"error": "an update is already being built"}, 409)
    started = False
    try:
        out = deploy(s.root, body.get("force"), body.get("note"), on_done=s.deploy_lock.release)
        started = True
        return self._json(out)
    except Exception as exc:  # noqa: BLE001 - missing key, share unreachable
        return self._json({"error": "%s: %s" % (type(exc).__name__, exc)}, 500)
    finally:
        if not started:
            s.deploy_lock.release()


Handler.do_POST = _do_post


def make_server(role, root, port=None, bind="127.0.0.1", bind_all=False,
                approval_dir=os.path.join("~", ".talkdisk", "approvals")):
    srv = Dashboard((("" if bind_all else bind), DEFAULT_PORTS[role] if port is None else port),
                    role, root, approval_dir)
    srv.bind_all = bind_all
    return srv


def bind_with_retry(role, root, port, tries=10, **kw):
    """Bind the dashboard; when the port is taken, try the next one (up to `tries` ports)."""
    first = DEFAULT_PORTS[role] if port is None else port
    last = None
    for p in range(first, first + tries):
        try:
            return make_server(role, root, p, **kw)
        except OSError as exc:  # EADDRINUSE / EACCES
            last = exc
            print("talkdisk: port %d is not available (%s), trying %d" % (p, exc.strerror or exc, p + 1), flush=True)
    raise SystemExit("no free port in %d-%d: %s" % (first, first + tries - 1, last))


def open_browser(url):
    """Open the default browser; from WSL fall back to the Windows side. Never fails the server."""
    try:
        if webbrowser.open(url):
            return
    except Exception:  # noqa: BLE001
        pass
    for cmd in (["wslview", url], ["explorer.exe", url], ["cmd.exe", "/c", "start", "", url]):
        if shutil.which(cmd[0]):
            try:
                subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                return
            except OSError:
                continue
    print("talkdisk: could not open a browser, open %s yourself" % url)


def main(argv=None):
    talkdisk_sql._ensure_env()  # always load .env (real environment variables win)
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("role", choices=["dev", "prod"])
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--port", type=int, help="default: dev 8765, prod 8766")
    ap.add_argument("--bind-all", action="store_true", help="listen on every interface (NOT advised: no login)")
    ap.add_argument("--approval-dir", default=os.path.join("~", ".talkdisk", "approvals"),
                    help="prod: the agent's approval folder (read only, to show what waits)")
    ap.add_argument("--open", action="store_true", help="open the dashboard in the browser once it listens")
    a = ap.parse_args(argv)
    root = tc.resolve_root(a.root)
    srv = bind_with_retry(a.role, root, a.port, bind_all=a.bind_all, approval_dir=a.approval_dir)
    url = "http://127.0.0.1:%d" % srv.server_address[1]
    print("talkdisk %s dashboard on %s  (read-only, root=%s)" % (a.role, url, root), flush=True)
    if a.open:
        open_browser(url)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


# ------------------------------------------------------------------ the page (one file, no external assets)

PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>talkdisk __ROLE__</title>
<style>
:root{--bg:#f6f7f9;--card:#fff;--fg:#1c2430;--mut:#667085;--line:#e3e7ed;--ok:#157f4b;--bad:#c4321c;--warn:#a86a00;--acc:#2456d6;--chip:#eef1f6}
@media (prefers-color-scheme:dark){:root{--bg:#10141a;--card:#181e27;--fg:#e6eaf0;--mut:#8b96a8;--line:#2a3340;--ok:#4cc38a;--bad:#ff7b66;--warn:#e0a84a;--acc:#7da2ff;--chip:#222b38}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.45 system-ui,Segoe UI,sans-serif}
header{display:flex;gap:16px;align-items:center;padding:10px 20px;background:var(--card);border-bottom:1px solid var(--line);position:sticky;top:0;z-index:2;flex-wrap:wrap}
h1{font-size:16px;margin:0}.role{background:var(--acc);color:#fff;border-radius:4px;padding:1px 8px;font-size:12px;text-transform:uppercase}
/* buttons in the page body and the drawer (zero specificity: .sw .stp .rty .del .x etc. override it) */
:where(main,#drawer) button{font:inherit;font-size:13px;font-weight:500;padding:5px 14px;border-radius:7px;border:1px solid var(--line);background:var(--chip);color:var(--fg);cursor:pointer;transition:background .15s,border-color .15s,color .15s,box-shadow .15s}
:where(main,#drawer) button:hover:not(:disabled){border-color:var(--acc);box-shadow:0 1px 6px rgba(0,0,0,.18)}
:where(main,#drawer) button:active:not(:disabled){transform:translateY(1px)}
:where(main,#drawer) button:disabled{opacity:.5;cursor:default}
:where(main,#drawer) button:focus-visible{outline:2px solid var(--acc);outline-offset:2px}
button.btn.warn{background:transparent;border-color:var(--warn);color:var(--warn)}button.btn.warn:hover:not(:disabled){background:var(--warn);border-color:var(--warn);color:var(--card)}
button.btn.danger{background:var(--bad);border-color:var(--bad);color:#fff}button.btn.danger:hover:not(:disabled){filter:brightness(1.12);border-color:var(--bad)}
nav{display:flex;gap:4px;flex-wrap:wrap}nav button{background:none;border:0;color:var(--mut);padding:6px 12px;border-radius:6px;cursor:pointer;font:inherit}
.sw{display:inline-flex;align-items:center;gap:8px;background:none;border:0;padding:0;cursor:pointer;color:var(--mut);font:inherit}.sw i{position:relative;width:38px;height:22px;border-radius:11px;background:var(--line);transition:background .2s}.sw i:after{content:"";position:absolute;top:3px;left:3px;width:16px;height:16px;border-radius:50%;background:#fff;box-shadow:0 1px 3px rgba(0,0,0,.35);transition:transform .2s}.sw.on i{background:var(--ok)}.sw.on i:after{transform:translateX(16px)}.sw.on{color:var(--fg)}.sw:focus-visible i{outline:2px solid var(--acc);outline-offset:2px}
.stp{width:26px;height:26px;border-radius:6px;border:0;background:var(--bad);color:#fff;font-size:12px;line-height:1;cursor:pointer;vertical-align:middle;margin-left:12px}.stp:hover{filter:brightness(1.15)}.rty{margin-left:12px;background:none;border:1px solid var(--warn);color:var(--warn);border-radius:6px;padding:2px 10px;cursor:pointer;font:inherit;vertical-align:middle}.rty:hover{background:var(--warn);color:var(--card)}
input[type=checkbox]{appearance:none;-webkit-appearance:none;flex:none;position:relative;width:38px;height:22px;margin:0 6px 0 0;border-radius:11px;background:var(--line);cursor:pointer;vertical-align:middle;transition:background .2s}input[type=checkbox]:after{content:"";position:absolute;top:3px;left:3px;width:16px;height:16px;border-radius:50%;background:#fff;box-shadow:0 1px 3px rgba(0,0,0,.35);transition:transform .2s}input[type=checkbox]:checked{background:var(--ok)}input[type=checkbox]:checked:after{transform:translateX(16px)}input[type=checkbox]:focus-visible{outline:2px solid var(--acc);outline-offset:2px}input[type=checkbox]:disabled{opacity:.5;cursor:default}label:has(>input[type=checkbox]){display:inline-flex;align-items:center;cursor:pointer}
.del{margin-left:12px;vertical-align:middle;display:inline-flex;align-items:center;justify-content:center;width:30px;height:28px;padding:0;background:none;border:1px solid transparent;color:var(--mut);border-radius:7px;cursor:pointer}.del:hover{background:var(--bad);border-color:var(--bad);color:#fff}.del svg{display:block}
nav button.on{background:var(--chip);color:var(--fg);font-weight:600}.sp{flex:1}.mut{color:var(--mut)}
main{padding:20px;max-width:1300px;margin:0 auto}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin-bottom:16px}
.card{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px 14px}.card .k{color:var(--mut);font-size:12px}.card .v{font-size:22px;font-weight:600}
.card .s{font-size:12px;color:var(--mut)}table{width:100%;border-collapse:collapse;background:var(--card);border:1px solid var(--line);border-radius:8px;overflow:hidden}
th,td{text-align:left;padding:7px 10px;border-bottom:1px solid var(--line);vertical-align:top}th{font-size:12px;color:var(--mut);font-weight:600;background:var(--chip)}
tr.gone{opacity:.55}tr.click{cursor:pointer}tr.click:hover{background:var(--chip)}.pill{display:inline-block;padding:0 8px;border-radius:10px;font-size:12px;background:var(--chip)}
.ok{color:var(--ok)}.bad{color:var(--bad)}.warn{color:var(--warn)}.pill.ok{background:color-mix(in srgb,var(--ok) 15%,transparent)}.pill.bad{background:color-mix(in srgb,var(--bad) 15%,transparent)}.pill.warn{background:color-mix(in srgb,var(--warn) 18%,transparent)}
pre{background:var(--chip);padding:10px;border-radius:6px;overflow:auto;max-height:340px;margin:6px 0;white-space:pre-wrap;word-break:break-word;font:12px/1.4 ui-monospace,Consolas,monospace}
h2{font-size:14px;margin:18px 0 8px}.bar{height:8px;background:var(--chip);border-radius:4px;min-width:90px}.bar i{display:block;height:100%;background:var(--acc);border-radius:4px}
.banner{padding:10px 14px;border-radius:8px;margin-bottom:12px;border:1px solid var(--bad);color:var(--bad);background:color-mix(in srgb,var(--bad) 10%,transparent)}
.banner.warn{border-color:var(--warn);color:var(--warn);background:color-mix(in srgb,var(--warn) 10%,transparent)}
dl{display:grid;grid-template-columns:max-content 1fr;gap:4px 14px;margin:0}dt{color:var(--mut)}dd{margin:0;word-break:break-word}
.tip{font-size:12px;color:var(--mut);margin-top:6px}input,select{background:var(--card);color:var(--fg);border:1px solid var(--line);border-radius:6px;padding:4px 8px;font:inherit}
#drawer{position:fixed;top:0;right:0;width:min(var(--dw,640px),100%);height:100%;background:var(--card);border-left:1px solid var(--line);padding:18px;overflow:auto;transform:translateX(100%);transition:.15s;z-index:5}
#grip{display:none;position:fixed;top:0;bottom:0;right:calc(min(var(--dw,640px),100%) - 4px);width:8px;cursor:col-resize;z-index:6;touch-action:none}#grip:hover,#grip.drag{background:var(--acc);opacity:.45}#drawer.open+#grip{display:block}body.dragging{user-select:none;cursor:col-resize}
#drawer.open{transform:none;box-shadow:-8px 0 30px rgba(0,0,0,.2)}#drawer a{color:var(--acc)}#drawer .acts{display:flex;gap:8px;margin:8px 0}#drawer .x{float:right;position:sticky;top:0;z-index:2;cursor:pointer;background:var(--card);border:0;color:var(--mut);font-size:24px;line-height:1;padding:2px 8px}
.mbk{position:fixed;inset:0;background:rgba(8,12,18,.55);backdrop-filter:blur(2px);display:flex;align-items:center;justify-content:center;z-index:20;animation:mfade .12s ease-out}.mbx{background:var(--card);color:var(--fg);border:1px solid var(--line);border-radius:12px;box-shadow:0 18px 50px rgba(0,0,0,.45);width:min(440px,calc(100% - 32px));padding:20px 22px;animation:mpop .14s ease-out}.mbx h3{margin:0 0 8px;font-size:16px}.mbx p{margin:0 0 18px;color:var(--mut);line-height:1.5;white-space:pre-wrap}.mbx .mact{display:flex;justify-content:flex-end;gap:10px}.mbx.bad h3{color:var(--bad)}@keyframes mfade{from{opacity:0}}@keyframes mpop{from{opacity:0;transform:translateY(8px) scale(.97)}}
</style></head><body>
<header><h1>talkdisk</h1><span class="role">__ROLE__</span><nav id="nav"></nav><span class="sp"></span>
<span class="mut" id="stamp"></span><label class="mut"><input type="checkbox" id="auto" checked> auto-refresh</label></header>
<main id="main"></main><aside id="drawer"></aside><div id="grip" title="Drag to resize"></div>
<script>
const ROLE="__ROLE__",TOKEN="__TOKEN__";
const TABS=[["overview","Overview"],["agents","Agents"],["jobs","Jobs"],["schedules","Schedules"]]
 .concat(ROLE==="dev"?[["stats","Stats"],["history","History"],["requests","From prod"],["deploy","Deploy"]]:[["approvals","Approvals"],["requests","To dev"],["log","Agent log"],["config","Config"]]);
let tab=location.hash.slice(1)||"overview";if(!TABS.some(t=>t[0]===tab))tab="overview";
const $=s=>document.querySelector(s);
const esc=v=>String(v==null?"":v).replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const api=async p=>{let r;for(let i=0;;i++){try{r=await fetch("/api/"+p);break}catch(e){if(i>=3)throw e;await new Promise(z=>setTimeout(z,300*(i+1)))}}   /* "Failed to fetch" = connection blip: retry before giving up */
const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);return j};
const dur=s=>s==null?"":s<1?(s*1000).toFixed(0)+" ms":s<90?s.toFixed(1)+" s":s<5400?(s/60).toFixed(1)+" min":(s/3600).toFixed(1)+" h";
const ago=iso=>{if(!iso)return"";const s=(Date.now()-Date.parse(iso))/1000;return isNaN(s)?esc(iso):(s<0?"in "+dur(-s):dur(s)+" ago")};
const kb=b=>b==null?"":b<1024?b+" B":b<1048576?(b/1024).toFixed(1)+" KB":(b/1048576).toFixed(1)+" MB";
const pill=(t,c)=>`<span class="pill ${c||cls(t)}">${esc(t==null?"":t)}</span>`;
function cls(s){s=String(s);return /^(ok|finished|active|approved|true)$/.test(s)?"ok":/fail|error|reject|timeout|cancel|expired|declin|false/.test(s)?"bad":/run|wait|queue|await|pending|paused|prepar/.test(s)?"warn":""}
const card=(k,v,s,c)=>`<div class="card"><div class="k">${esc(k)}</div><div class="v ${c||""}">${v}</div><div class="s">${s||""}</div></div>`;
const table=(heads,rows,empty)=>rows.length?`<table><tr>${heads.map(h=>`<th>${h}</th>`).join("")}</tr>${rows.join("")}</table>`:`<p class="mut">${empty||"Nothing to show."}</p>`;
const dl=o=>`<dl>${Object.entries(o).filter(([,v])=>v!=null&&v!=="").map(([k,v])=>`<dt>${esc(k)}</dt><dd>${typeof v==="object"?`<pre>${esc(JSON.stringify(v,null,2))}</pre>`:esc(v)}</dd>`).join("")}</dl>`;

const V={
async overview(){const o=await api("overview"),a=o.agent,c=o.counts;let h="";
 if(!a.alive)h+=`<div class="banner">Prod agent is not alive${a.heartbeat?` (last heartbeat ${ago(a.heartbeat)})`:" (no heartbeat file yet)"}. Jobs will wait in the queue.</div>`;
 if(a.heartbeat&&!a.layout_ok)h+=`<div class="banner">Agent folder layout ${a.layout} differs from this code: update PROD.</div>`;
 if(o.last_agent_error)h+=`<div class="banner warn"><button class="btn" style="float:right" title="Hide this error until the agent hits a new one" onclick="dismissError()">Dismiss</button>Last agent error: <pre>${esc(JSON.stringify(o.last_agent_error,null,2))}</pre></div>`;
 if(o.agents_alive>1)h+=`<div class="banner">${o.agents_alive} agents are alive on this shared folder: <a href="#agents" onclick="go('agents')">see the Agents tab</a> and stop the extras.</div>`;
 if(c.awaiting_approval)h+=`<div class="banner warn">${c.awaiting_approval} job(s) waiting for a person on PROD to approve.</div>`;
 h+=`<div class="grid">`+card("Agent",a.alive?"alive":"down",a.heartbeat?"heartbeat "+ago(a.heartbeat)+(a.host?" · "+esc(a.host):""):"",a.alive?"ok":"bad")
  +card("Queued",c.queued,"waiting for the agent",c.queued?"warn":"")+card("Running",c.running,o.running.map(j=>"#"+j.id+" "+esc(j.op)).join(", "))
  +card("Awaiting approval",c.awaiting_approval,"",c.awaiting_approval?"warn":"")+card("Finished",c.finished,"kept for 24 h")
  +card("Schedules",o.schedules,o.schedules_paused+" paused · "+o.schedules_failing+" failing",o.schedules_failing?"bad":"")
  +(ROLE==="dev"?card("Asks from prod",o.prod_requests_waiting,"not answered yet",o.prod_requests_waiting?"warn":""):card("Requests to dev",o.prod_requests_waiting,"not answered yet"))
  +card("Disk free",o.disk.free_gb+" GB","of "+o.disk.total_gb+" GB (this machine)")+`</div>`;
 const st=Object.entries(o.recent_by_status);
 h+=`<h2>Recent results (last ${st.reduce((n,x)=>n+x[1],0)} finished jobs)</h2><p>${st.length?st.map(([k,v])=>pill(k)+" "+v).join(" &nbsp; "):'<span class="mut">none</span>'}</p>`;
 h+=`<h2>This machine</h2>`+dl({role:o.role,host:o.host,data_source:o.data_source,shared_folder:o.root,python:o.python,code_version:o.code_version,installed_package:o.installed})
 return h},
async agents(){const d=await api("agents"),A=d.agents;let h="";
 if(d.alive>1)h+=`<div class="banner">${d.alive} agents are alive on this shared folder. Only one should run: stop the extras${ROLE==="dev"?" below":" (on the prod machine: <code>python src/prod_agent.py agents</code>, then <code>stop-agent &lt;instance&gt;</code>)"}.</div>`;
 if(!d.alive)h+=`<div class="banner warn">No registered agent is alive. An agent from older code does not register: check the Overview heartbeat.</div>`;
 h+=`<div class="tip">Each agent process registers itself here every second. Old, stopped entries disappear after a day. ${ROLE==="dev"?"<b>Stop</b> lets the agent finish its running job and exit; <b>Force stop</b> kills the job too; on a stale or stopping agent it marks the entry force stopped.":"Stopping is done from DEV or the prod CLI."}</div>`;
 return h+table(["Instance","State","Host","PID","Version","Started","Heartbeat","Running"].concat(ROLE==="dev"?[""]:[]),A.map(a=>`<tr><td><code>${esc(a.instance)}</code></td><td>${a.forced?pill("force stopped","bad"):a.stopping?pill("stopping","warn"):a.alive?pill("alive","ok"):pill("stale","bad")}</td><td>${esc(a.host)}</td><td>${a.pid}</td><td>${esc(a.agent_version)}</td><td>${ago(a.started_at)}</td><td>${Math.round(a.age_sec)}s ago</td><td>${a.running?"#"+a.running.id+" "+esc(a.running.op):""}</td>`+(ROLE==="dev"?`<td>${a.forced||(!a.alive&&!a.stopping)?"":`${a.alive&&!a.stopping?`<button onclick="stopAgent('${esc(a.instance)}',false)" class="btn warn">Stop</button> `:""}<button onclick="stopAgent('${esc(a.instance)}',true)" class="btn danger">&#9632; Force stop</button>`}</td>`:"")+`</tr>`),"No agent has registered yet.")},
async jobs(){const j=await api("jobs"),pages=Math.max(1,Math.ceil(j.length/jobSize));if(jobPage>pages)jobPage=pages;if(jobPage<1)jobPage=1;
 const from=(jobPage-1)*jobSize,part=j.slice(from,from+jobSize),
 bar=`<p class="mut">Rows per page <select onchange="setJobSize(+this.value)">${[10,20,50].map(n=>`<option${n===jobSize?" selected":""}>${n}</option>`).join("")}</select> &nbsp; <button class="btn" ${jobPage<=1?"disabled":""} onclick="jobGo(${jobPage-1})">&lsaquo; Prev</button> Page ${jobPage} of ${pages} (${j.length?from+1:0}-${from+part.length} of ${j.length}) <button class="btn" ${jobPage>=pages?"disabled":""} onclick="jobGo(${jobPage+1})">Next &rsaquo;</button></p>`;
 return `<div class="tip">Newest ${j.length} jobs in the shared folder. Click a row for the log and error. Result data is never shown here.</div>`+bar+
 table(["ID","Op","State","Status","Queue","By","Created","Run","Rows","Note"],part.map(x=>`<tr class="click" onclick="job(${x.id})"><td>${x.id}</td><td>${esc(x.op)}</td><td>${pill(x.stopping&&x.state!=="finished"?"stopping":x.state)}</td><td>${x.status?pill(x.status):""}</td><td>${esc(x.queue)}</td><td>${esc(x.by)}</td><td title="${esc(x.created_at)}">${ago(x.created_at)}</td><td>${dur(x.duration_sec)}</td><td>${x.rows==null?"":x.rows+(x.truncated?" (cut)":"")}</td><td>${esc(x.note)}</td></tr>`))+(j.length>jobSize?bar:"")},
async schedules(){const all=await api("schedules"),nd=all.filter(x=>x.deleted).length,nc=all.filter(isEnded).length,
 s=all.filter(x=>x.deleted?showDeleted:(isEnded(x)?showEnded:true));
 return `<p class="mut"><label><input type="checkbox" id="showend" ${showEnded?"checked":""} onchange="showEnded=this.checked;render()"> show completed schedules that will not run again (${nc})</label> &nbsp; <label><input type="checkbox" id="showdel" ${showDeleted?"checked":""} onchange="showDeleted=this.checked;render()"> show deleted schedules (${nd})</label></p>`+table(["ID","Op","Cron","Status","Next run","Last run","Runs","Last runs","Note","Enabled"],s.map(x=>`<tr class="click${x.deleted?" gone":""}" onclick="if(!event.target.closest('button'))sched(${x.id})"><td>${x.id}</td><td>${esc(x.op)}</td><td><code>${esc(x.cron)}</code> ${esc(x.tz)}<div>${esc(cronText(x.cron))}</div><div class="mut">until ${esc(x.until)}</div></td><td>${pill(x.paused?"paused":x.status)}${x.paused_reason?`<div class="mut">${esc(x.paused_reason)}</div>`:""}${x.last_error?`<div class="bad">${esc(JSON.stringify(x.last_error))}</div>`:""}</td><td>${x.next_run?esc(x.next_run):""}</td><td>${ago(x.last_run_at)} ${x.last_status?pill(x.last_status):""}</td><td>${x.run_count==null?"":x.run_count}</td><td>${x.runs.map(r=>pill(r.status)).join(" ")}</td><td>${esc(x.note)}</td><td style="white-space:nowrap">${x.deleted?`<span class="mut">deleted</span> ${x.restorable?`<button class="rty" title="Restore this schedule (same id, op and cron)" onclick="restoreSched(${x.id})">&#8634; Restore</button>`:`<span class="mut" title="Deleted before backups existed">(cannot restore)</span>`}`:`<button class="sw${off(x)?"":" on"}" role="switch" aria-checked="${!off(x)}" ${x.status==="completed"?"disabled":""} title="${x.status==="completed"?"Completed (run limit reached): no next run, cannot be enabled again":x.paused?"Paused: click to enable":"Enabled: click to pause"}" onclick="pauseSched(${x.id},${!off(x)})"><i></i>${off(x)?"Off":"On"}</button> ${x.running?`<button class="stp" title="Force stop the run in progress" onclick="stopSched(${x.id})">&#9632;</button>`:(x.runs.length&&x.runs[0].status!=="ok"&&!x.paused&&x.status==="active"?`<button class="rty" title="Run again now (last run: ${esc(x.runs[0].status)})" onclick="retrySched(${x.id})">&#8635; Retry</button>`:"")} <button class="del" title="Delete this schedule" aria-label="Delete schedule ${x.id}" onclick="delSched(${x.id})"><svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 6h18"/><path d="M8 6V4h8v2"/><path d="M19 6l-1 14H6L5 6"/><path d="M10 11v6M14 11v6"/></svg></button>`}</td></tr>`),"No schedules.")},
async stats(){const s=await api("stats");const ops=Object.entries(s.operations);
 const mx=Math.max(1,...ops.map(([,o])=>o.run_sec.p95||0));
 return `<h2>Operations (all recorded jobs)</h2>`+table(["Op","Count","Success","Queue p50","Approval p50","Run p50","Run p95","Rows p50","Max result","Cut"],ops.map(([k,o])=>`<tr><td>${esc(k)}</td><td>${o.count}</td><td class="${o.success_rate==null?"":o.success_rate<.9?"bad":"ok"}">${o.success_rate==null?"":(o.success_rate*100).toFixed(0)+"%"}</td><td>${dur(o.queue_wait_sec.p50)}</td><td>${dur(o.approval_wait_sec.p50)}</td><td>${dur(o.run_sec.p50)}</td><td><div class="bar"><i style="width:${((o.run_sec.p95||0)/mx*100).toFixed(0)}%"></i></div>${dur(o.run_sec.p95)}</td><td>${o.rows_p50==null?"":o.rows_p50}</td><td>${kb(o.result_bytes_max)}</td><td>${o.truncated||""}</td></tr>`),"No data yet (the MCP server syncs results into jobs.db).")+
 `<h2>Scheduled runs</h2>`+table(["Op","Runs","Success","Run p50","Run p95"],Object.entries(s.schedules).map(([k,o])=>`<tr><td>${esc(k)}</td><td>${o.runs}</td><td>${(o.success_rate*100).toFixed(0)}%</td><td>${dur(o.run_sec_p50)}</td><td>${dur(o.run_sec_p95)}</td></tr>`),"No scheduled runs recorded.")},
async history(){const h=await api("history?limit=100");return table(["ID","Op","Status","Queue","Approval","Run","Total","Rows","By","Created","Note / error"],h.map(r=>`<tr><td>${r.id}</td><td>${esc(r.op)}</td><td>${r.status?pill(r.status):pill("pending","warn")}${r.runs!=null?` <span style="color:var(--mut)">${r.runs} run${r.runs==1?"":"s"}</span>`:""}</td><td>${dur(r.queue_wait_sec)}</td><td>${dur(r.approval_wait_sec)}</td><td>${dur(r.run_sec)}</td><td>${dur(r.total_sec)}</td><td>${r.result_rows==null?"":r.result_rows}</td><td>${esc(r.submitted_by)}</td><td>${ago(r.created_at)}</td><td>${esc(r.error||r.note)}</td></tr>`),"No history yet.")},
async requests(){const r=await api("prod_requests");let h="";
 if(ROLE==="dev"){const asks=await api("asks");h+=`<h2>Questions waiting for your answer</h2>`+table(["ID","Job","Question","From","Asked"],asks.map(a=>`<tr><td>${a.id}</td><td>${a.job_id==null?"":a.job_id}</td><td>${esc(a.question)}<div class="mut">${esc(a.context)}</div></td><td>${esc(a.from)}</td><td>${ago(a.created_at)}</td></tr>`),"None. Answer with the dev_reply MCP tool.");
  const kv=await api("kv");h+=`<h2>KV store (keys only)</h2>`+table(["Key","Size","Updated","By"],kv.map(k=>`<tr><td>${esc(k.key)}</td><td>${kb(k.size)}</td><td>${ago(k.updated_at)}</td><td>${esc(k.updated_by)}</td></tr>`),"Empty.")}
 return h+`<h2>Requests from prod (latest ${r.length})</h2>`+table(["ID","Kind","State","Status","Job","From","Created","Question / key"],r.map(x=>`<tr><td>${x.id}</td><td>${esc(x.kind)}</td><td>${pill(x.state)}</td><td>${x.status?pill(x.status):""}</td><td>${x.job_id==null?"":x.job_id}</td><td>${esc(x.host)} ${esc(x.by)}</td><td>${ago(x.created_at)}</td><td>${esc(x.question||x.key)}</td></tr>`),"No requests.")},
async deploy(){const d=await api("deploy"),a=d.agent;let h="";
 if(!d.key_ok)h+=`<div class="banner">${esc(d.key_error)}. Updates cannot be signed.</div>`;
 if(!a.alive)h+=`<div class="banner warn">Prod agent is not alive: the update will wait in the queue until it is.</div>`;
 h+=`<div class="tip">Builds and signs this machine's code and queues <code>agent.update</code> (same as scripts/update_prod.sh). Prod verifies the signature, deploys and restarts itself.</div>`
  +`<div class="grid">`+card("Local code",esc(d.local_version||"?"),d.installed_local?"installed: "+esc(JSON.stringify(d.installed_local)):"")+card("Prod agent",a.alive?"alive":"down",a.host?esc(a.host)+" · "+ago(a.heartbeat):"",a.alive?"ok":"bad")+card("Signing key",d.key_ok?"set":"missing","",d.key_ok?"ok":"bad")+`</div>`
  +`<p><input id="dnote" placeholder="note (optional)" size="40"> <label><input type="checkbox" id="dforce"> force (allow an older package)</label></p>`
  +`<p><button id="dgo" onclick="pushProd()" ${d.key_ok?"":"disabled"}>Push to prod</button> <span id="dmsg" class="mut"></span></p>`;
 return h},
async approvals(){const a=await api("approvals");let h=`<div class="tip">Review the script, then Approve or Reject. The terminal also works: <code>python src/prod_agent.py approvals</code>. Approvals folder: ${esc(a.dir)}</div>`;
 if(!a.exists)h+=`<p class="mut">The approvals folder does not exist yet (nothing was ever gated).</p>`;
 h+=`<h2>Waiting (${a.pending.length})</h2>`+(a.pending.length?a.pending.map(r=>{const args=Object.assign({},r.args),sc=args.script;delete args.script;return `<div class="card" style="margin-bottom:10px"><b>${esc(r.key)}</b> ${pill(r.op,"warn")} <span class="mut">by ${esc(r.submitted_by)} · requested ${ago(r.requested_at)}</span>${r.kind==="schedule"?`<div>cron <code>${esc(r.cron)}</code> ${esc(r.tz)} until ${esc(r.until)}</div>`:""}${r.note?`<div>${esc(r.note)}</div>`:""}${Object.keys(args).length?`<pre>${esc(JSON.stringify(args,null,2))}</pre>`:""}${sc!=null?`<pre>${esc(sc)}</pre>`:""}<p><button onclick="decide('${esc(r.key)}',true)">Approve</button> <button onclick="decide('${esc(r.key)}',false)">Reject</button></p></div>`}).join(""):`<p class="mut">Nothing is waiting.</p>`);
 return h+`<h2>Recently decided</h2>`+table(["Key","Decision","By","At","Reason"],(a.decided||[]).map(d=>`<tr><td>${esc(d.key)}</td><td>${pill(d.approved?"approved":"rejected")}</td><td>${esc(d.by)}</td><td>${ago(d.at)}</td><td>${esc(d.reason)}</td></tr>`),"No decisions archived.")},
async log(){const l=await api("agent_log");return `<div class="tip">Last lines of agent.log (audit log written by the agent).</div><pre id="agentlog" style="max-height:70vh">${esc(l.lines.join("\n"))}</pre>`},
async config(){const c=await api("config");const yes=b=>pill(b?"set":"missing",b?"ok":"warn");
 return `<h2>Allowed operations (${c.ops.length})</h2><p>${c.ops.map(o=>pill(o,"")).join(" ")}</p><h2>Environment (names only, values are never shown)</h2>`+dl(Object.fromEntries(Object.entries(c.env_set).map(([k,v])=>[k,v?"set":"MISSING"])))+
 `<p class="tip">.env file next to src/: ${c.env_file?"found":"not found"}</p><h2>SQL hosts configured</h2><p>${c.sql_hosts&&c.sql_hosts.length?c.sql_hosts.map(h=>pill(h,"")).join(" "):'<span class="mut">none / unknown</span>'}</p><h2>Python packages</h2><p>${Object.entries(c.packages).map(([k,v])=>pill(k+(v?"":" missing"),v?"ok":"warn")).join(" ")}</p><h2>Command line tools on PATH</h2><p>${Object.entries(c.tools).map(([k,v])=>pill(k+(v?"":" missing"),v?"ok":"warn")).join(" ")}</p>`}
};
async function job(id){const d=$("#drawer");d.className="open";d.innerHTML="Loading...";
 try{const j=await api("job?id="+id);d.innerHTML=`<button class="x" onclick="$('#drawer').className=''">×</button><h2 style="margin-top:0">Job ${j.id} ${pill(j.state)} ${j.status?pill(j.status):""}</h2>`+`<p class="acts">${j.state!=="finished"&&j.state!=="preparing"?(j.stopping?`<span class="mut">stop requested...</span>`:`<button class="btn danger" onclick="stopJob(${j.id})">&#9632; Stop</button>`):""}${j.state==="finished"&&ROLE==="dev"?`<button class="btn${j.status&&j.status!=="ok"?" warn":""}" onclick="rerunJob(${j.id})">&#8635; ${j.status&&j.status!=="ok"?"Retry (failed)":"Rerun"}</button>`:""}</p>`+(ROLE==="prod"&&j.state==="awaiting_approval"?`<p><button onclick="decide('job-${j.id}',true)">Approve</button> <button onclick="decide('job-${j.id}',false)">Reject</button></p>`:"")+dl({op:j.op,note:j.note,submitted_by:j.by,created_at:j.created_at,queue:j.queue,picked_up_at:j.picked_up_at,started_at:j.started_at,finished_at:j.finished_at,duration:dur(j.duration_sec),rows:j.rows,result_size:kb(j.result_bytes),approved_by:j.approved_by,stop_request:j.stop,timeout_sec:j.timeout,ttl_sec:j.ttl})+
  `<h2>Arguments</h2><pre>${esc(JSON.stringify(j.args,null,2))}</pre>`+(j.error?`<h2 class="bad">Error</h2><pre>${esc(JSON.stringify(j.error,null,2))}</pre>`:"")+`<h2>Log</h2><pre id="joblog">${esc((j.log||[]).join("\n")||"(empty)")}</pre>`;const jl=$("#joblog");if(jl)jl.scrollTop=jl.scrollHeight}
 catch(e){d.innerHTML=`<button class="x" onclick="$('#drawer').className=''">×</button><p class="bad">${esc(e.message)}</p>`}}
const MON=["","Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"],DOW=["Sun","Mon","Tue","Wed","Thu","Fri","Sat","Sun"];
function cronPart(f,names,unit){ // "1,5", "9-17", "*/10", "9-17/2" -> words
 return f.split(",").map(t=>{const m=t.match(/^(\*|\d+|\d+-\d+)(?:\/(\d+))?$/);if(!m)return t;
  const nm=v=>names?(names[+v]||v):v,[a,b]=m[1].split("-");
  if(m[2])return "every "+m[2]+" "+unit+"s"+(m[1]==="*"?"":" from "+nm(a)+(b?" to "+nm(b):""));
  return b?nm(a)+" to "+nm(b):nm(a)}).join(", ")}
function cronText(c){const f=String(c||"").trim().split(/\s+/);if(f.length!==5)return "";
 const [mi,h,dom,mo,dow]=f,two=v=>String(v).padStart(2,"0"),num=/^\d+$/;let t;
 if(mi==="*"&&h==="*")t="Every minute";
 else if(/^\*\/\d+$/.test(mi)&&h==="*")t="Every "+mi.slice(2)+" minutes";
 else if(num.test(mi)&&h==="*")t=mi==="0"?"Every hour, on the hour":"Every hour at minute "+mi;
 else if(num.test(mi)&&num.test(h))t="At "+two(h)+":"+two(mi);
 else if(num.test(mi)&&/^\d+(,\d+)+$/.test(h))t="At "+h.split(",").map(x=>two(x)+":"+two(mi)).join(" and ");
 else if(num.test(mi))t="At minute "+mi+", hour "+cronPart(h,null,"hour");
 else t="Minute "+cronPart(mi,null,"minute")+", hour "+cronPart(h,null,"hour");
 const d=[];
 if(dom!=="*")d.push("on day "+cronPart(dom,null,"day")+" of the month");
 if(dow!=="*")d.push("on "+cronPart(dow,DOW,"day"));
 if(dom!=="*"&&dow!=="*")d.splice(1,0,"or");
 if(mo!=="*")d.push("in "+cronPart(mo,MON,"month"));
 return t+(d.length?", "+d.join(" "):(t[0]==="A"&&t[1]==="t"?", every day":""))}
let showDeleted=false,showEnded=false,jobPage=1,jobSize=10;try{jobSize=[10,20,50].includes(+localStorage.getItem("jobSize"))?+localStorage.getItem("jobSize"):10}catch(e){}
const off=x=>x.paused||x.status==="completed";
const isEnded=x=>!x.deleted&&["completed","expired","rejected"].includes(x.status);
const XBTN=`<button class="x" onclick="$('#drawer').className=''">×</button>`;
async function sched(id){const d=$("#drawer");d.className="open";d.innerHTML="Loading...";
 try{const x=await api("schedule?id="+id);
  d.innerHTML=XBTN+`<h2 style="margin-top:0">Schedule ${x.id} ${pill(x.paused?"paused":x.status)}</h2>`+dl({op:x.op,timeout:x.timeout?x.timeout+" s per run, then killed (status timeout)":"",cron:x.cron+" "+(x.tz||""),meaning:cronText(x.cron),until:x.until,note:x.note,next_run:x.next_run,last_run_at:x.last_run_at,runs:x.run_count,paused_reason:x.paused_reason})
   +`<h2>Input (arguments of every run)</h2><pre>${esc(JSON.stringify(x.args,null,2))}</pre>`
   +`<h2>Runs (latest ${x.runs.length} of ${x.runs_total})</h2><div class="tip">Click a run for its log and result details. Result data is never shown here.</div>`
   +table(["Run (minute)","Status","Duration","Rows"],x.runs.map(r=>`<tr class="click" onclick="schedRun(${x.id},'${esc(r.run)}')"><td><code>${esc(r.run)}</code></td><td>${pill(r.status)}</td><td>${dur(r.duration_sec)}</td><td>${r.rows==null?"":r.rows}</td></tr>`),"No runs yet.")}
 catch(e){d.innerHTML=XBTN+`<p class="bad">${esc(e.message)}</p>`}}
async function schedRun(id,run){const d=$("#drawer");d.innerHTML="Loading...";
 try{const x=await api("schedule?id="+id+"&run="+encodeURIComponent(run));
  d.innerHTML=XBTN+`<p><a href="#" onclick="sched(${id});return false">&larr; schedule ${id}</a></p><h2 style="margin-top:0">Run ${esc(x.run)} ${pill(x.status)}</h2>`
   +`<p class="acts">${x.status==="running"?`<button class="btn warn" onclick="runStop(${id},'${esc(x.run)}',false)">&#9632; Stop</button><button class="btn danger" onclick="runStop(${id},'${esc(x.run)}',true)">&#9632; Force stop</button>`:(x.status!=="ok"?`<button class="btn warn" onclick="runRetry(${id})">&#8635; Retry</button>`:"")}</p>`
   +dl({schedule:x.schedule,op:x.op,finish_code:x.finish_code,rows:x.rows,truncated:x.truncated})
   +(x.result_meta?`<h2>Result (metadata only)</h2>`+dl(x.result_meta):"")
   +(x.error?`<h2 class="bad">Error</h2><pre>${esc(JSON.stringify(x.error,null,2))}</pre>`:"")
   +`<h2>Log</h2><pre id="joblog">${esc((x.log||[]).join("\n")||"(empty)")}</pre>`;const jl=$("#joblog");if(jl)jl.scrollTop=jl.scrollHeight}
 catch(e){d.innerHTML=XBTN+`<p class="bad">${esc(e.message)}</p>`}}
const DANGER=/^(Force stop|Stop|Delete|Deploy)/;
function dialog(msg,ok,danger,title,cancel){return new Promise(res=>{
 const o=document.createElement("div");o.className="mbk";
 o.innerHTML=`<div class="mbx${danger?" bad":""}" role="dialog" aria-modal="true"><h3></h3><p></p><div class="mact"></div></div>`;
 o.querySelector("h3").textContent=title;o.querySelector("p").textContent=msg;
 const act=o.querySelector(".mact"),done=v=>{document.removeEventListener("keydown",key,true);o.remove();res(v)};
 const key=e=>{if(e.key==="Escape"){e.preventDefault();done(false)}};document.addEventListener("keydown",key,true);
 const mk=(t,cls,v)=>{const b=document.createElement("button");b.className="btn "+cls;b.textContent=t;b.onclick=()=>done(v);act.appendChild(b);return b};
 let first;if(cancel)first=mk("Cancel","",false);const okb=mk(ok,danger?"danger":"",true);
 o.addEventListener("mousedown",e=>{if(e.target===o)done(false)});document.body.appendChild(o);(danger&&first?first:okb).focus()})}
function ask(msg){const v=(msg.match(/^(Force stop|Stop|Delete|Restore|Queue|Run|Deploy)/)||["Confirm"])[0];
 return dialog(msg,v,DANGER.test(msg),"Please confirm",true)}
function say(msg){return dialog(String(msg),"OK",false,"Something went wrong",false)}
async function stopAgent(inst,now){
 if(!await ask("Stop prod agent "+inst+(now?" NOW (its running job is killed; a stale entry is marked force stopped)":" (it finishes its running job first)")+"?"))return;
 try{const r=await fetch("/api/stop_agent",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({instance:inst,now:now})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);render()}
 catch(e){say(e.message)}}
function jobGo(n){jobPage=n;render()}
function setJobSize(n){jobSize=n;jobPage=1;try{localStorage.setItem("jobSize",n)}catch(e){}render()}
async function pauseSched(id,paused){
 try{const r=await fetch("/api/schedule_pause",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({id:id,paused:paused})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);render()}
 catch(e){say(e.message)}}
async function dismissError(){
 try{const r=await fetch("/api/dismiss_error",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:"{}"});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);render()}
 catch(e){say(e.message)}}
async function restoreSched(id){if(!await ask("Restore schedule "+id+"? It starts again from run 0 (if its end date has passed it runs 7 more days)."))return;
 try{const r=await fetch("/api/schedule_restore",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({id:id})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);render()}
 catch(e){say(e.message)}}
async function sigSched(id,what){
 try{const r=await fetch("/api/schedule_"+what,{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({id:id})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);render()}
 catch(e){say(e.message)}}
async function jobPost(what,id){
 const r=await fetch("/api/job_"+what,{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({id:id})});
 const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);return j}
async function stopJob(id){if(!await ask("Stop job "+id+"? A running job is killed (process tree) and a waiting one never starts; it ends as cancelled."))return;
 try{await jobPost("stop",id);job(id)}catch(e){say(e.message)}}
async function rerunJob(id){if(!await ask("Queue job "+id+" again with the same operation and arguments?"))return;
 try{const j=await jobPost("rerun",id);job(j.id);render()}catch(e){say(e.message)}}
async function runStop(id,run,force){if(!await ask((force?"Force stop":"Stop")+" this run of schedule "+id+"? Its process tree is killed and the run ends as cancelled."+(force?" If no agent is running it (a leftover run), it is just closed as cancelled.":"")))return;
 try{const r=await fetch("/api/schedule_stop",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({id:id,run:run,force:!!force})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);setTimeout(()=>schedRun(id,run),1500)}catch(e){say(e.message)}}
async function runRetry(id){
 if(!await askRetry(id))return;
 try{const r=await fetch("/api/schedule_retry",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({id:id})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);setTimeout(()=>sched(id),1500)}catch(e){say(e.message)}}
async function stopSched(id){if(await ask("Force stop the run in progress of schedule "+id+"? Its process tree is killed and the run ends as cancelled."))sigSched(id,"stop")}
const askRetry=id=>ask("Run schedule "+id+" again now? It runs once, outside its cron times, with the same operation and arguments.");
async function retrySched(id){if(await askRetry(id))sigSched(id,"retry")}
async function delSched(id){
 if(!await ask("Delete schedule "+id+"? It stops running and cannot be restored."))return;
 try{const r=await fetch("/api/schedule_delete",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({id:id})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);render()}
 catch(e){say(e.message)}}
async function decide(key,ok){
 let reason="";if(!ok)reason=prompt("Reason for rejecting (optional)")??null;if(reason===null)return;
 if(ok&&!await ask("Run "+key+" on PROD exactly as shown?"))return;
 try{const r=await fetch(ok?"/api/approve":"/api/reject",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({key:key,reason:reason})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);$('#drawer').className='';render()}
 catch(e){say(e.message)}}
async function pushProd(){const f=$("#dforce").checked;
 if(!await ask("Deploy this machine's code to PROD"+(f?" (force)":"")+"? The prod agent will restart."))return;
 const b=$("#dgo"),m=$("#dmsg");b.disabled=true;m.textContent="reserving job...";
 try{const r=await fetch("/api/update",{method:"POST",headers:{"Content-Type":"application/json","X-Talkdisk-Token":TOKEN},body:JSON.stringify({force:f,note:$("#dnote").value})});
  const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);
  m.innerHTML="preparing job "+j.job_id+" (building and signing the package)";job(j.job_id)}
 catch(e){m.innerHTML=`<span class="bad">${esc(e.message)}</span>`}b.disabled=false}
async function render(){if(tab==="deploy"&&$("#dgo")&&$("#dgo").disabled)return;try{$("#main").innerHTML=await V[tab]();if(tab==="log"){const p=$("#agentlog");if(p)p.scrollTop=p.scrollHeight}$("#stamp").textContent="updated "+new Date().toLocaleTimeString()}catch(e){if(e instanceof TypeError&&$("#main").children.length){$("#stamp").textContent="connection lost, retrying... (showing data from "+$("#stamp").textContent.replace("updated ","")+")"}else $("#main").innerHTML=`<div class="banner">${esc(e.message)}</div>`}}
function nav(){$("#nav").innerHTML=TABS.map(t=>`<button class="${t[0]===tab?"on":""}" onclick="go('${t[0]}')">${t[1]}</button>`).join("")}
function go(t){tab=t;location.hash=t;nav();render()}
document.addEventListener('mousedown',e=>{const d=$('#drawer');if(d.classList.contains('open')&&!d.contains(e.target)&&e.target.id!=='grip')d.className=''});
(function(){const R=document.documentElement,g=$('#grip');let w=0;try{w=+localStorage.getItem('drawerW')||0}catch(e){}
 const set=v=>{w=Math.max(320,Math.min(v,innerWidth-40));R.style.setProperty('--dw',w+'px')};if(w)set(w);
 g.addEventListener('pointerdown',e=>{e.preventDefault();g.setPointerCapture(e.pointerId);g.classList.add('drag');document.body.classList.add('dragging')});
 g.addEventListener('pointermove',e=>{if(g.classList.contains('drag'))set(innerWidth-e.clientX)});
 const end=()=>{if(!g.classList.contains('drag'))return;g.classList.remove('drag');document.body.classList.remove('dragging');try{localStorage.setItem('drawerW',w)}catch(e){}};
 g.addEventListener('pointerup',end);g.addEventListener('pointercancel',end)})();document.addEventListener('keydown',e=>{if(e.key==='Escape')$('#drawer').className=''});
nav();render();setInterval(()=>{if($("#auto").checked&&!$("#drawer").classList.contains("open")&&tab!=="deploy")render()},5000);
</script></body></html>
"""

if __name__ == "__main__":
    sys.exit(main())
