"""DEV side: request catalog operations and cron schedules from PROD.

    export TALKDISK_ROOT=/mnt/c/talkdisk
    python src/dev_client.py ops                                   # the catalog

    python src/dev_client.py run sql.select host=sqlprod01 database=Reporting "query=SELECT TOP 5 * FROM dbo.Txs"
    python src/dev_client.py run file.list 'path=D:\\landing' pattern=*.csv
    python src/dev_client.py run file.wait 'path=D:\\landing\\done.flag' timeout_sec=900
    python src/dev_client.py run blob.show account=myacct container=raw name=2026/12/03/txs.parquet
    python src/dev_client.py run blob.parquet account=myacct container=raw name=x.parquet rows=10
    python src/dev_client.py run powershell.run -f script.ps1      # waits for approval on prod
    python src/dev_client.py submit blob.list account=myacct container=raw prefix=2026/  # no wait
    python src/dev_client.py result 42 --wait 60
    python src/dev_client.py status

    python src/dev_client.py schedule add "*/15 * * * *" file.exists 'path=D:\\landing\\*.csv' --days 7
    python src/dev_client.py schedule list | runs 43 | remove 43
    python src/dev_client.py schedule disable 43 --for 12h     # or --until ISO; omit both = until enable
    python src/dev_client.py schedule enable 43

Arguments are key=value (values parsed as JSON when possible, else text), or
--args '{"json": "object"}'. For powershell.run, -f FILE / -c CODE sets `script`.
Exit code of run/result: 0 ok, 1 otherwise, 2 no result yet.
"""

import argparse
import getpass
import sqlite3
import json
import os
import re
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv

import talkdisk_common as tc
import talkdisk_cron
import talkdisk_metrics
import talkdisk_ops
import talkdisk_sql
import talkdisk_bundle
import talkdisk_update

load_dotenv()

def _validate_dev(op, args):
    """Same rules as prod, except allowlists that only exist in the prod .env."""
    return talkdisk_ops.validate_job(op, args, prod_config=False)


QUEUES = ("priority", "normal")


def submit(root, op, args=None, timeout=3600, ttl=21600, note="", db=None, queue="normal", job_id=None):
    """Queue a job for prod. queue="priority" runs it ahead of the normal queue (see ask_prod / set_queue).
    agent.update (also when retried) always goes to the priority queue."""
    if op == "agent.update":
        queue = "priority"
    if queue not in QUEUES:
        raise ValueError("queue must be one of %s" % ", ".join(QUEUES))
    args = _validate_dev(op, args or {})
    budget = talkdisk_ops.wait_seconds(op, args)
    timeout = max(int(timeout), int(budget) + 60)
    if talkdisk_ops.needs_approval(op):
        ttl = max(int(ttl), 3600)
    tc.ensure_layout(root)
    check_agent_layout(root)
    user, created = getpass.getuser(), tc.utcnow_iso()
    cols = talkdisk_metrics.submission_columns("job", op, args, timeout, int(ttl))
    if job_id is None:
        job_id = tc.next_job_id(root, tc.resolve_db(db), op, note, user, created, extra=cols)
    else:  # ID reserved earlier (reserve_update): fill in the audit columns now that the arguments are known
        _fill_reserved(tc.resolve_db(db), job_id, note, cols)
    job = {"id": job_id, "op": op, "args": args, "timeout": timeout, "ttl_sec": int(ttl),
           "note": note, "submitted_by": user, "created_at": created, "queue": queue}
    tc.write_main(tc.jobs_dir(root), job_id, job)
    return job_id


def _fill_reserved(db_path, job_id, note, cols):
    con = sqlite3.connect(db_path, timeout=30, isolation_level=None)
    try:
        sets = dict(cols, note=note)
        con.execute("UPDATE jobs SET %s WHERE id=?" % ",".join("%s=?" % k for k in sets),
                    tuple(sets.values()) + (job_id,))
    finally:
        con.close()


def reserve_update(root, force=False, note="", db=None):
    """Allocate the agent.update job ID up front and mark it `preparing` (building and signing the package can take
    a while on a slow share). There is no main.json yet, so PROD cannot see it; update_prod(job_id=...) completes it."""
    tc.ensure_layout(root)
    check_agent_layout(root)
    user, created = getpass.getuser(), tc.utcnow_iso()
    cols = talkdisk_metrics.submission_columns("job", "agent.update", {"force": bool(force)}, 3600, 21600)
    job_id = tc.next_job_id(root, tc.resolve_db(db), "agent.update", note or "update prod code (preparing)", user, created,
                            extra=cols)
    folder = tc.id_dir(tc.jobs_dir(root), job_id)
    os.makedirs(folder, exist_ok=True)
    tc.write_json_atomic(os.path.join(folder, tc.PREPARING_FILE),
                         {"id": job_id, "op": "agent.update", "submitted_by": user, "created_at": created,
                          "note": note, "queue": "priority"})
    return job_id


def update_prod(root, src=None, force=False, note="", db=None, job_id=None):
    """Build and sign a code package from the project folder `src` (default: this project) into <root>/updates and queue an
    `agent.update` job for it. Prod verifies the signature, deploys, runs `uv sync` if dependencies changed
    and restarts itself. Returns (job_id, package info)."""
    if job_id is None:
        job_id = reserve_update(root, force=force, note=note, db=db)
    folder = tc.id_dir(tc.jobs_dir(root), job_id)
    try:
        pkg = talkdisk_update.build(src or tc.PROJECT_DIR, talkdisk_update.updates_dir(root))
    except BaseException as exc:  # the reserved ID must not stay "preparing" forever
        _fail_preparing(folder, exc)
        raise
    submit(root, "agent.update", {"package": pkg["name"], "sha256": pkg["sha256"], "force": bool(force)},
           note=note or "update prod code to %s" % pkg["agent_version"], db=db, job_id=job_id)
    try:
        os.remove(os.path.join(folder, tc.PREPARING_FILE))
    except OSError:
        pass
    return job_id, pkg


def _fail_preparing(folder, exc):
    try:
        tc.write_json_atomic(os.path.join(folder, tc.ERROR_FILE),
                             {"error": "update build failed: %s: %s" % (type(exc).__name__, exc)})
        tc.write_finished(folder, 1)
    except OSError:
        pass


def retry_job(root, job_id, overrides=None, note="", queue=None, db=None):
    """Queue a new job from the main.json of an earlier one (any status), optionally changing arguments:
    `overrides` is merged over the original args (a None value drops that arg), then validated like any submit.
    The original is untouched; returns (new_job_id, op, args). Needs the old job folder (cleanup.py removes them after 24h)."""
    try:
        old = tc.read_json(tc.id_file(tc.jobs_dir(root), job_id, tc.MAIN_FILE))
    except (OSError, ValueError):
        raise ValueError("job %d not found (or already cleaned up): cannot retry it" % job_id) from None
    args = dict(old.get("args") or {})
    for k, v in (overrides or {}).items():
        if v is None:
            args.pop(k, None)
        else:
            args[k] = v
    new_id = submit(root, old["op"], args, timeout=old.get("timeout") or 3600,
                    ttl=old.get("ttl_sec") or 21600,
                    note=note or "retry of %d%s" % (job_id, " with " + ", ".join(sorted(overrides)) if overrides else ""),
                    db=db, queue=queue or old.get("queue") or "normal")
    return new_id, old["op"], args


def get_result(root, job_id, wait=0.0, poll=1.0, db=None):
    """The job's result once its `finished` marker exists, else None (after waiting up to `wait` seconds).

    Failures are results too (status failed / rejected / agent_error ...); the exit code is in
    result["finish_code"] (0 = succeeded). Progress while it runs: job_log()."""
    folder = tc.id_dir(tc.jobs_dir(root), job_id)
    deadline = time.time() + wait
    while True:
        code = tc.read_finished(folder)
        if code is not None:
            res = tc.read_json(os.path.join(folder, tc.RESULT_FILE))
            res["finish_code"] = code
            try:  # record timings as soon as dev sees the result
                talkdisk_metrics.sync(root, db)
            except Exception:  # noqa: BLE001 - metrics must never break result delivery
                pass
            return res
        if time.time() >= deadline:
            return None
        time.sleep(poll)


def job_log(root, job_id, lines=20):
    """Last lines of the job's live log (jobs/<id>/log.log); empty until the prod agent picks it up."""
    return tc.tail_log(tc.id_dir(tc.jobs_dir(root), job_id), lines)


def job_state(root, job_id):
    st = tc.chan_state(tc.jobs_dir(root), job_id)
    return {"finished": "finished",
            "awaiting_approval": "awaiting_approval (a person on prod must run "
                                 "`python src/prod_agent.py approve %d`)" % job_id}.get(st, st)


def _read_heartbeat(root):
    """(timestamp, host, layout) from the highest-id file in heartbeat/ (older agents: agent.heartbeat); layout
    is 1 for agents that predate id folders. DEV is the one that deletes heartbeat files older than 5 minutes."""
    tc.clean_heartbeats(root)
    text, _ = tc.read_latest_heartbeat(root)
    ts, _, rest = text.strip().partition(" ")
    words = rest.split()
    layout = 1
    for w in words[1:]:
        if w.startswith("layout="):
            layout = int(w[7:]) if w[7:].isdigit() else 1
    return ts, (words[0] if words else ""), layout


def check_agent_layout(root):
    """Refuse to queue jobs for a live prod agent that uses another folder layout: it would never see them."""
    try:
        ts, host, layout = _read_heartbeat(root)
        alive = (datetime.now(timezone.utc) - tc.parse_iso(ts)).total_seconds() < tc.agent_fresh_sec()
    except (FileNotFoundError, ValueError):
        return
    if alive and layout != tc.LAYOUT_VERSION:
        raise RuntimeError("the prod agent on %s uses folder layout %s but this DEV uses layout %s; update "
                           "the code on PROD and restart the agent" % (host, layout, tc.LAYOUT_VERSION))


# ------------------------------------------------------- ping / status / queue (ping.json -> pong.json)

def ask_prod(root, action, task_id=None, queue=None, timeout=300.0, poll=0.2, reason=None):
    """Ask the prod agent something through the single request file ping.json and wait for its answer in
    pong.json. action: ping | status (needs task_id) | promote | demote (need task_id) | set_queue.

    The agent answers from a background thread, so a busy agent (long job running) still replies; an
    answer that never comes means the agent is down or stuck. DEV is the only writer of ping.json and
    the agent the only writer of pong.json, so the two files cannot be corrupted by concurrent writes."""
    tc.ensure_layout(root)
    req = {"nonce": uuid.uuid4().hex, "action": action, "asked_at": tc.utcnow_iso(), "by": getpass.getuser()}
    if task_id is not None:
        req["id"] = int(task_id)
    if queue is not None:
        req["queue"] = queue
    if reason:
        req["reason"] = str(reason)[:500]
    t0 = time.time()
    tc.write_json_atomic(os.path.join(root, tc.PING_FILE), req)
    while True:
        try:
            ans = tc.read_json(os.path.join(root, tc.PONG_FILE))
            if ans.get("nonce") == req["nonce"]:
                ans["latency_sec"] = round(time.time() - t0, 2)
                return ans
        except (FileNotFoundError, ValueError):
            pass
        if time.time() - t0 >= timeout:
            out = {"ok": False, "action": action, "error": "no answer from the prod agent within %ss" % timeout,
                   "agent": {k: v for k, v in agent_status(root).items()
                             if k in ("agent_alive", "heartbeat_age_sec", "agent_host", "layout")}}
            if action == "ping":
                out["pong"] = False
            return out
        time.sleep(poll)


def ping(root, timeout=300.0):
    """pong=True (plus what the agent is running and both queue lengths) when the prod agent is alive."""
    return ask_prod(root, "ping", timeout=timeout)


def task_status(root, task_id, timeout=300.0):
    """The prod agent's own view of a task: queue and position, running time, result code, schedule state."""
    return ask_prod(root, "status", task_id, timeout=timeout)


def set_queue(root, task_id, queue, timeout=300.0):
    """Promote a waiting task to the priority queue, or demote it back to the normal queue."""
    if queue not in QUEUES:
        raise ValueError("queue must be one of %s" % ", ".join(QUEUES))
    return ask_prod(root, "promote" if queue == "priority" else "demote", task_id, timeout=timeout)


def stop_task(root, task_id, reason="", timeout=300.0):
    """Stop a task: kill it if it is running, cancel it if it is waiting (or waiting for approval).

    Two steps, both by DEV: (1) write jobs/<id>/stop.json in the task's incoming folder, so the queue will
    never start it (even if the agent is down or restarts) and a running one is killed within a second;
    (2) ask the agent through ping.json for an immediate answer. Either way the task ends as a normal
    finished task: `finished` marker (exit code 130), result.json status "cancelled", logs kept."""
    tc.ensure_layout(root)
    jobs = tc.jobs_dir(root)
    marked = False
    if os.path.exists(tc.id_file(jobs, task_id, tc.MAIN_FILE)):
        if tc.read_finished(tc.id_dir(jobs, task_id)) is not None:
            return {"ok": False, "id": int(task_id), "stop_marked": False,
                    "error": "task %s already finished (exit code %s)" % (
                        task_id, tc.read_finished(tc.id_dir(jobs, task_id)))}
        tc.write_json_atomic(tc.id_file(jobs, task_id, tc.STOP_FILE), {
            "id": int(task_id), "reason": str(reason or "")[:500], "by": getpass.getuser(), "at": tc.utcnow_iso()})
        marked = True
    res = ask_prod(root, "stop", task_id, timeout=timeout, reason=reason)
    res["stop_marked"] = marked
    if marked and not res.get("ok") and "already finished" in str(res.get("error")):
        # The agent acted on stop.json before it read the ping: that is the stop working, not a failure.
        try:
            done = tc.read_json(tc.id_file(jobs, task_id, tc.RESULT_FILE))
        except (FileNotFoundError, ValueError):
            done = {}
        if done.get("status") == "cancelled":
            return {"ok": True, "id": int(task_id), "stop_marked": True, "action": "stop",
                    "was": "waiting or running", "result": "cancelled by the agent from stop.json (status cancelled, "
                    "exit code %s)" % tc.read_finished(tc.id_dir(jobs, task_id)), "latency_sec": res.get("latency_sec")}
    if not res.get("ok") and marked and "no answer" in str(res.get("error")):
        res["note"] = ("the agent did not answer, but jobs/%s/stop.json is written: the queue will not start it, "
                       "and a running one is killed as soon as the agent is back" % tc.id_name(task_id))
    return res


def list_agents(root):
    """Every prod agent process that registered in agents/ (alive = heartbeat under 60 s). More than one alive
    agent on one shared folder is a mistake: stop the extras with stop_agent."""
    return tc.list_agents(root)


def stop_agent(root, instance, now=False, wait=20.0, poll=0.5):
    """Ask ONE agent instance to exit by writing agents/<instance>.stop.json (no ping: with duplicate agents the
    single pong file is ambiguous). Graceful (default): it finishes the job it is running and takes no new one.
    now=True: the running job is killed (status cancelled) too. Waits up to `wait` s for the agent to leave."""
    tc.request_agent_stop(root, instance, "now" if now else "graceful", getpass.getuser())
    t0 = time.time()
    while time.time() - t0 < wait:
        if not os.path.exists(tc.agent_file(root, instance)):
            return {"ok": True, "instance": instance, "exited": True, "mode": "now" if now else "graceful"}
        time.sleep(poll)
    return {"ok": True, "instance": instance, "exited": False, "mode": "now" if now else "graceful",
            "note": "stop requested but the agent is still running: it finishes its current job first (use now=True), "
                    "or it is an old version without this feature or is hung: on the prod machine run "
                    "`python src/prod_agent.py agents` then `kill <pid>`"}


def agent_status(root):
    info = {"root": root}
    try:
        ts, host, layout = _read_heartbeat(root)
        age = (datetime.now(timezone.utc) - tc.parse_iso(ts)).total_seconds()
        info.update(agent_host=host, heartbeat=ts, heartbeat_age_sec=round(age, 1), agent_alive=age < tc.agent_fresh_sec(),
                    layout=layout)
        if layout != tc.LAYOUT_VERSION:
            info["layout_mismatch"] = "agent uses layout %s, DEV expects %s: update PROD" % (layout, tc.LAYOUT_VERSION)
    except (FileNotFoundError, ValueError):
        info.update(agent_alive=False, heartbeat=None)
    agents = [a for a in list_agents(root) if a["alive"]]
    info["agents"] = [{k: a.get(k) for k in ("instance", "pid", "host", "agent_version", "started_at", "status",
                                             "running")} for a in agents]
    if len(agents) > 1:
        info["duplicate_agents"] = ("%d agents are alive on this shared folder; stop the extras (dev_client.py "
                                    "stop-agent <instance>)" % len(agents))
    counts = tc.count_states(tc.jobs_dir(root))
    info.update(inbox=counts["queued"], running=counts["running"], done=counts["finished"],
                pending_approval=counts["awaiting_approval"])
    sdir = tc.schedules_dir(root)
    info["schedules"] = len([i for i in tc.list_ids(sdir)
                             if os.path.exists(tc.id_file(sdir, i, tc.MAIN_FILE))])
    try:
        info["last_agent_error"] = tc.read_json(os.path.join(root, "agent.last_error.json"))
    except (FileNotFoundError, ValueError):
        pass
    return info


# ------------------------------------------------------------------ schedules

def _parse_stop_time(value):
    """ISO timestamp -> aware UTC datetime. A timestamp without an offset is taken as UTC."""
    try:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("until must be an ISO timestamp, e.g. 2026-12-03T18:30:00+00:00 (got %r)" % (value,))
    return (dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt).astimezone(timezone.utc)


def schedule_add(root, cron, op, args=None, days=7, tz="local", timeout=600, note="", db=None,
                 max_runs=0, count_succeeded_only=False, until=None):
    """max_runs: 0 = run until the end date; N > 0 = stop after N runs (N successful runs when
    count_succeeded_only). until: ISO stop timestamp; replaces `days` when given."""
    expr = talkdisk_cron.validate(cron)
    max_runs = int(max_runs or 0)
    if max_runs < 0:
        raise ValueError("max_runs must be 0 (no limit) or a positive number")
    if tz not in ("local", "utc"):
        raise ValueError("tz must be 'local' (prod machine time) or 'utc'")
    if until is None or until == "":
        if not 0 < float(days) <= 366:
            raise ValueError("days must be between 0 and 366 (prod agent default limit is 30)")
        until_dt = None
    else:
        until_dt = _parse_stop_time(until)
        if until_dt <= datetime.now(timezone.utc):
            raise ValueError("until is in the past")
    if talkdisk_ops.is_one_off(op):
        raise ValueError("%s is one-off only and cannot be scheduled" % op)
    args = _validate_dev(op, args or {})
    timeout = max(int(timeout), int(talkdisk_ops.wait_seconds(op, args)) + 60)
    tc.ensure_layout(root)
    user, now = getpass.getuser(), datetime.now(timezone.utc)
    created = now.isoformat(timespec="seconds")
    sid = tc.next_job_id(root, tc.resolve_db(db), "schedule:" + op, note, user, created,
                         extra=talkdisk_metrics.submission_columns("schedule", op, args, timeout, cron=expr))
    sched = {"id": sid, "op": op, "args": args, "cron": expr, "tz": tz, "timeout": timeout,
             "note": note, "submitted_by": user, "created_at": created,
             "until": (until_dt or now + timedelta(days=float(days))).isoformat(timespec="seconds"),
             "max_runs": max_runs, "count_succeeded_only": bool(count_succeeded_only) and max_runs > 0}
    os.makedirs(tc.id_dir(tc.schedules_dir(root), sid), exist_ok=True)
    main = {k: sched[k] for k in ("id", "op", "args", "timeout", "note", "submitted_by", "created_at")}
    when = {k: sched[k] for k in ("id", "cron", "tz", "created_at", "until", "max_runs",
                                           "count_succeeded_only")}
    tc.write_json_atomic(tc.id_file(tc.schedules_dir(root), sid, tc.MAIN_FILE), main)
    tc.write_json_atomic(tc.id_file(tc.schedules_dir(root), sid, tc.SCHEDULE_FILE), when)  # last = the commit
    return sid


def schedule_remove(root, sid):
    return tc.remove_schedule(root, sid)      # keeps deleted.json so the dashboard can restore it


_DURATION_PART = re.compile(r"(\d+(?:\.\d+)?)\s*([smhdw])", re.I)
_UNIT_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
MAX_DISABLE_DAYS = 366


def parse_duration(text):
    """'30m', '1h', '12h', '3d', '1d12h', '1 week' -> timedelta. Bare numbers are not accepted."""
    t = str(text).strip().lower().replace("hours", "h").replace("hour", "h").replace("days", "d") \
        .replace("day", "d").replace("weeks", "w").replace("week", "w").replace("minutes", "m") \
        .replace("minute", "m").replace("mins", "m").replace("min", "m")
    parts = _DURATION_PART.findall(t)
    if not parts or _DURATION_PART.sub("", t).strip(" ,") != "":
        raise ValueError("bad duration %r; use e.g. 30m, 1h, 12h, 3d, 1d12h, 1w" % text)
    delta = timedelta(seconds=sum(float(n) * _UNIT_SECONDS[u] for n, u in parts))
    if delta <= timedelta(0):
        raise ValueError("duration must be greater than zero")
    if delta > timedelta(days=MAX_DISABLE_DAYS):
        raise ValueError("duration is over %d days; omit it to disable until enabled" % MAX_DISABLE_DAYS)
    return delta


def _schedule_exists(root, sid):
    sdir = tc.schedules_dir(root)
    return all(os.path.exists(tc.id_file(sdir, sid, n)) for n in (tc.MAIN_FILE, tc.SCHEDULE_FILE))


def schedule_disable(root, sid, duration=None, until=None, reason="", now=None):
    """Pause a schedule. No duration/until = disabled until schedule_enable. Missed runs are NOT caught up.

    duration: '1h', '12h', '3d', ...   until: ISO timestamp (no timezone = UTC). Give at most one.
    """
    if duration and until:
        raise ValueError("give either duration or until, not both")
    if not _schedule_exists(root, sid):
        raise ValueError("schedule %s not found" % sid)
    now = now or datetime.now(timezone.utc)
    end = None
    if duration:
        end = now + parse_duration(duration)
    elif until:
        try:
            end = datetime.fromisoformat(str(until))
        except ValueError:
            raise ValueError("bad until %r; use ISO format e.g. 2026-12-05T08:00:00Z" % until)
        if end.tzinfo is None:
            end = end.replace(tzinfo=timezone.utc)
        if end <= now:
            raise ValueError("until is in the past")
        if end - now > timedelta(days=MAX_DISABLE_DAYS):
            raise ValueError("until is over %d days away; omit it to disable until enabled" % MAX_DISABLE_DAYS)
    ctl = {"id": int(sid), "disabled": True, "until": end.isoformat(timespec="seconds") if end else None,
           "set_at": now.isoformat(timespec="seconds"), "set_by": getpass.getuser(), "reason": reason or ""}
    tc.ensure_layout(root)
    tc.write_json_atomic(tc.id_file(tc.schedules_dir(root), sid, tc.CONTROL_FILE), ctl)
    return ctl


def schedule_enable(root, sid):
    """Re-enable a paused schedule. Returns True if it had a pause switch."""
    try:
        os.remove(tc.id_file(tc.schedules_dir(root), sid, tc.CONTROL_FILE))
        return True
    except FileNotFoundError:
        if not _schedule_exists(root, sid):
            raise ValueError("schedule %s not found" % sid)
        return False


def schedule_pause_info(root, sid, now=None):
    """The active pause for a schedule as {'until': iso|None, 'set_at', 'set_by', 'reason'}, or None."""
    try:
        ctl = tc.read_json(tc.id_file(tc.schedules_dir(root), sid, tc.CONTROL_FILE))
    except (FileNotFoundError, ValueError):
        return None
    if not ctl.get("disabled"):
        return None
    if ctl.get("until") and tc.parse_iso(ctl["until"]) <= (now or datetime.now(timezone.utc)):
        return None  # timed pause has elapsed
    return {k: ctl.get(k) for k in ("until", "set_at", "set_by", "reason")}


def schedule_list(root):
    sdir = tc.schedules_dir(root)
    out = []
    for sid in tc.list_ids(sdir):
        main_p, when_p = tc.id_file(sdir, sid, tc.MAIN_FILE), tc.id_file(sdir, sid, tc.SCHEDULE_FILE)
        stf = tc.id_file(sdir, sid, tc.STATE_FILE)
        if not (os.path.exists(main_p) or os.path.exists(stf)):
            continue
        item = {"id": sid}
        try:
            s = dict(tc.read_json(main_p), **tc.read_json(when_p))
            args = dict(s.get("args") or {})
            if "script" in args:
                args["script"] = args["script"][:200]
            item.update(op=s.get("op"), args=args, cron=s.get("cron"), tz=s.get("tz"),
                        note=s.get("note"), until=s.get("until"), max_runs=s.get("max_runs", 0),
                        count_succeeded_only=s.get("count_succeeded_only", False))
        except FileNotFoundError:
            item["definition"] = "removed"
        except ValueError:
            item["definition"] = "unreadable"
        try:
            st = tc.read_json(stf)
            item.update({k: st.get(k) for k in ("status", "next_run", "last_run_at", "last_status",
                                                 "run_count", "succeeded_count", "error")})
            if st.get("last_error"):
                item["last_error"] = st["last_error"]  # the prod agent failed while handling this schedule
            if st.get("status") == "awaiting_approval":
                item["hint"] = "a person on prod must run `python src/prod_agent.py approve %s`" % item["id"]
        except (FileNotFoundError, ValueError):
            item["status"] = "pending (prod agent has not picked it up yet)"
        pause = schedule_pause_info(root, item["id"])
        if pause:
            item["disabled"] = True
            item["disabled_until"] = pause["until"] or "until enabled"
            if pause.get("reason"):
                item["disabled_reason"] = pause["reason"]
            item["next_run"] = None
        out.append(item)
    return out


def schedule_runs(root, sid, limit=5):
    """Latest runs of a schedule (each run is a folder with result.json, error.json, log.log, finished)."""
    d = os.path.join(tc.id_dir(tc.schedules_dir(root), sid), "runs")
    if not os.path.isdir(d):
        return []
    runs = []
    for n in sorted(x for x in os.listdir(d) if os.path.isdir(os.path.join(d, x)))[-int(limit):]:
        try:
            res = tc.read_json(os.path.join(d, n, tc.RESULT_FILE))
        except (FileNotFoundError, ValueError):
            res = {"status": "running", "run": n}
        res["finish_code"] = tc.read_finished(os.path.join(d, n))
        res["log_tail"] = tc.tail_log(os.path.join(d, n), 5) if res["finish_code"] not in (None, 0) else None
        runs.append(res)
    return runs


# ------------------------------------------------------------------------ CLI

def parse_kv(pairs, args_json=None, code=None, file=None):
    args = json.loads(args_json) if args_json else {}
    for p in pairs or []:
        k, sep, v = p.partition("=")
        if not sep:
            raise ValueError("expected key=value, got %r" % p)
        try:
            args[k] = json.loads(v)
        except ValueError:
            args[k] = v
    if file:
        with open(file, "r", encoding="utf-8") as fh:
            args["script"] = fh.read()
    elif code is not None:
        args["script"] = code
    return args


def _print_result(res):
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0 if res.get("status") == "ok" else 1


def _add_op_args(p):
    p.add_argument("op", choices=sorted(talkdisk_ops.OPS))
    p.add_argument("kv", nargs="*", metavar="key=value")
    p.add_argument("--args", dest="args_json", help="arguments as a JSON object")
    p.add_argument("-c", "--code", help="powershell.run: script text")
    p.add_argument("-f", "--file", help="powershell.run: script file")
    p.add_argument("--timeout", type=int, default=3600, help="max run time on prod (s)")
    p.add_argument("--note", default="", help="why; recorded in the prod audit log")


def main():
    talkdisk_sql._ensure_env()  # always load .env (real environment variables win)
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--db", help="local SQLite job-ID DB (or env %s)" % tc.DB_ENV)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("ops", help="list the operations prod accepts")
    p = sub.add_parser("bundle", help="build an offline install bundle for prod: code + all wheels (no GitHub/PyPI on prod)")
    p.add_argument("--python", default="3.12", help="prod's Python minor version (default 3.12)")
    p.add_argument("--platform", default="win_amd64", choices=sorted(talkdisk_bundle.PLATFORMS))
    p = sub.add_parser("update", help="build + sign a code package and have prod deploy it and restart")
    p.add_argument("--force", action="store_true", help="allow a package older than the installed one")
    p.add_argument("--note", default="")
    p.add_argument("--wait", type=float, default=300)
    for name in ("run", "submit"):
        p = sub.add_parser(name)
        _add_op_args(p)
        p.add_argument("--ttl", type=int, default=21600,
                       help="queue timeout: finish as timeout, unrun, if not started within (s), default 6h")
        if name == "run":
            p.add_argument("--wait", type=float, default=None, help="max seconds to wait (default timeout+60)")
    p = sub.add_parser("result"); p.add_argument("id", type=int); p.add_argument("--wait", type=float, default=0)
    sub.add_parser("status")
    p = sub.add_parser("ping", help="ask the prod agent for a pong (and what it is doing)")
    p.add_argument("--id", type=int, help="ask for the status of this task id instead")
    p.add_argument("--timeout", type=float, default=300.0)
    for qn, qh in (("promote", "move a waiting task to the priority queue"),
                   ("demote", "move a waiting task back to the normal queue")):
        p = sub.add_parser(qn, help=qh); p.add_argument("id", type=int); p.add_argument("--timeout", type=float, default=300.0)
    p = sub.add_parser("retry", help="queue a job again from an earlier one, optionally changing args (e.g. --set force=true)")
    p.add_argument("id", type=int)
    p.add_argument("--set", dest="sets", action="append", default=[], metavar="KEY=VALUE",
                   help="override/add an arg (value parsed as JSON, else text); KEY=null drops it; repeatable")
    p.add_argument("--note", default=""); p.add_argument("--wait", type=float, default=300)
    p = sub.add_parser("stop", help="stop a running task (kill) or cancel a waiting one")
    p.add_argument("id", type=int); p.add_argument("--reason", default=""); p.add_argument("--timeout", type=float, default=300.0)
    sub.add_parser("agents", help="list the prod agents running on the shared folder (more than one = duplicates)")
    p = sub.add_parser("stop-agent", help="ask one prod agent instance to exit (see `agents`)")
    p.add_argument("instance")
    p.add_argument("--now", action="store_true", help="kill the job it is running instead of letting it finish")
    p.add_argument("--wait", type=float, default=20.0)
    p = sub.add_parser("log", help="show the live log of a job (-f to follow until it finishes)")
    p.add_argument("id", type=int); p.add_argument("-n", type=int, default=50)
    p.add_argument("-f", "--follow", action="store_true")
    sub.add_parser("sync", help="copy result timings from the share into the local jobs DB")
    p = sub.add_parser("stats", help="per-operation counts, success rate, timing percentiles")
    p.add_argument("--since", help="ISO date/time, e.g. 2026-12-01")
    p.add_argument("--op")
    p = sub.add_parser("history", help="recent jobs with full audit/timing columns")
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--op")
    p.add_argument("--id", type=int)
    sp = sub.add_parser("schedule")
    ssub = sp.add_subparsers(dest="scmd", required=True)
    p = ssub.add_parser("add"); p.add_argument("cron", help='5-field cron, e.g. "0 9 * * MON-FRI"')
    _add_op_args(p)
    p.add_argument("--days", type=float, default=7, help="stop after this many days (default 7)")
    p.add_argument("--tz", choices=["local", "utc"], default="local")
    p.add_argument("--max-runs", type=int, default=0, help="stop after this many runs (default 0 = no limit)")
    p.add_argument("--count-succeeded-only", action="store_true",
                   help="with --max-runs: only successful runs count toward the limit")
    p.add_argument("--until", help="ISO stop timestamp (no offset = UTC); replaces --days")
    ssub.add_parser("list")
    p = ssub.add_parser("remove"); p.add_argument("id", type=int)
    p = ssub.add_parser("disable", help="pause a schedule: for a while (--for 1h|12h|3d) or until enabled")
    p.add_argument("id", type=int)
    p.add_argument("--for", dest="duration", help="e.g. 30m, 1h, 12h, 3d, 1d12h")
    p.add_argument("--until", help="ISO timestamp (no timezone = UTC)")
    p.add_argument("--reason", default="")
    p = ssub.add_parser("enable", help="resume a paused schedule"); p.add_argument("id", type=int)
    p = ssub.add_parser("runs"); p.add_argument("id", type=int); p.add_argument("--limit", type=int, default=5)
    a = ap.parse_args()

    if a.cmd == "ops":
        for name in sorted(talkdisk_ops.OPS):
            spec = talkdisk_ops.OPS[name]
            args = ", ".join(("%s" if req else "[%s]") % k for k, (_, req, _, _) in spec["args"].items())
            flags = (" (WRITE)" if spec.get("write") else "") + (" (APPROVAL)" if spec.get("approval") else "")
            print("%-17s %s%s" % (name, args, flags))
        return 0
    root = tc.resolve_root(a.root)
    try:
        if a.cmd == "status":
            print(json.dumps(agent_status(root), indent=2))
            return 0
        if a.cmd == "ping":
            res = task_status(root, a.id, a.timeout) if a.id is not None else ping(root, a.timeout)
            print(json.dumps(res, indent=2))
            return 0 if res.get("ok") else 1
        if a.cmd == "agents":
            print(json.dumps(list_agents(root), indent=2))
            return 0
        if a.cmd == "stop-agent":
            res = stop_agent(root, a.instance, a.now, a.wait)
            print(json.dumps(res, indent=2))
            return 0 if res.get("exited") else 1
        if a.cmd == "retry":
            ov = {}
            for kv in a.sets:
                k, sep, v = kv.partition("=")
                if not sep or not k:
                    raise ValueError("--set needs KEY=VALUE, got %r" % kv)
                try:
                    ov[k] = json.loads(v)
                except ValueError:
                    ov[k] = v
            new_id, op, _ = retry_job(root, a.id, ov, a.note, db=a.db)
            sys.stderr.write("[talkdisk] retry of %d (%s) submitted as id=%d\n" % (a.id, op, new_id))
            res = get_result(root, new_id, wait=a.wait, db=a.db)
            if res is None:
                sys.stderr.write("[talkdisk] no result yet; check: src/dev_client.py result %d\n" % new_id)
                return 2
            return _print_result(res)
        if a.cmd == "stop":
            res = stop_task(root, a.id, a.reason, a.timeout)
            print(json.dumps(res, indent=2))
            return 0 if res.get("ok") else 1
        if a.cmd in ("promote", "demote"):
            res = set_queue(root, a.id, "priority" if a.cmd == "promote" else "normal", a.timeout)
            print(json.dumps(res, indent=2))
            return 0 if res.get("ok") else 1
        if a.cmd == "bundle":
            res = talkdisk_bundle.build_bundle(tc.PROJECT_DIR, os.path.join(root, talkdisk_bundle.BUNDLES),
                                               a.python, a.platform)
            print(json.dumps(res, indent=2))
            return 0
        if a.cmd == "update":
            job_id, pkg = update_prod(root, force=a.force, note=a.note, db=a.db)
            sys.stderr.write("[talkdisk] package %s (agent %s) submitted as id=%d\n" % (
                pkg["name"], pkg["agent_version"], job_id))
            res = get_result(root, job_id, wait=a.wait, db=a.db)
            if res is None:
                sys.stderr.write("[talkdisk] no result yet; check: src/dev_client.py result %d\n" % job_id)
                return 2
            return _print_result(res)
        if a.cmd == "log":
            folder = tc.id_dir(tc.jobs_dir(root), a.id)
            shown = 0
            while True:
                lines = tc.tail_log(folder, 10 ** 6)
                for ln in (lines[-a.n:] if not shown else lines[shown:]):
                    print(ln)
                shown = len(lines)
                code = tc.read_finished(folder)
                if code is not None or not a.follow:
                    if code is not None:
                        print("[finished, exit code %d]" % code)
                    return 0 if code in (None, 0) else 1
                time.sleep(1.0)
        if a.cmd == "sync":
            print(json.dumps(talkdisk_metrics.sync(root, a.db)))
            return 0
        if a.cmd == "stats":
            talkdisk_metrics.sync(root, a.db)
            print(json.dumps(talkdisk_metrics.stats(a.db, a.since, a.op), indent=2))
            return 0
        if a.cmd == "history":
            talkdisk_metrics.sync(root, a.db)
            print(json.dumps(talkdisk_metrics.history(a.db, a.limit, a.op, a.id), indent=2, ensure_ascii=False))
            return 0
        if a.cmd == "result":
            res = get_result(root, a.id, wait=a.wait, db=a.db)
            if res is None:
                print(json.dumps({"id": a.id, "state": job_state(root, a.id)}))
                return 2
            return _print_result(res)
        if a.cmd == "schedule":
            if a.scmd == "add":
                args = parse_kv(a.kv, a.args_json, a.code, a.file)
                sid = schedule_add(root, a.cron, a.op, args, a.days, a.tz, a.timeout, a.note, a.db,
                              a.max_runs, a.count_succeeded_only, a.until)
                now = datetime.now() if a.tz == "local" else datetime.now(timezone.utc).replace(tzinfo=None)
                out = {"id": sid, "cron": talkdisk_cron.validate(a.cron),
                       "next_run_estimate": talkdisk_cron.Cron(a.cron).next_after(now).isoformat()}
                if talkdisk_ops.needs_approval(a.op):
                    out["note"] = "needs approval on prod: python src/prod_agent.py approve %d" % sid
                print(json.dumps(out))
            elif a.scmd == "list":
                print(json.dumps(schedule_list(root), indent=2, ensure_ascii=False))
            elif a.scmd == "disable":
                print(json.dumps(schedule_disable(root, a.id, a.duration, a.until, a.reason)))
            elif a.scmd == "enable":
                print("enabled" if schedule_enable(root, a.id) else "was not disabled")
            elif a.scmd == "remove":
                print("removed" if schedule_remove(root, a.id) else "not found")
            else:
                print(json.dumps(schedule_runs(root, a.id, a.limit), indent=2, ensure_ascii=False))
            return 0
        args = parse_kv(a.kv, a.args_json, a.code, a.file)
        job_id = submit(root, a.op, args, a.timeout, a.ttl, a.note, a.db)
    except (ValueError, talkdisk_cron.CronError, talkdisk_bundle.BundleError) as exc:  # OpRejected is a ValueError
        sys.stderr.write("[talkdisk] %s: %s\n" % (type(exc).__name__, exc))
        return 2

    sys.stderr.write("[talkdisk] submitted id=%d\n" % job_id)
    if talkdisk_ops.needs_approval(a.op):
        sys.stderr.write("[talkdisk] %s needs approval on prod if the agent runs with --approval manual: "
                         "python src/prod_agent.py approve %d\n" % (a.op, job_id))
    if a.cmd == "submit":
        print(job_id)
        return 0
    wait = a.wait if a.wait is not None else max(a.timeout, talkdisk_ops.wait_seconds(a.op, args)) + 60
    res = get_result(root, job_id, wait=wait, db=a.db)
    if res is None:
        sys.stderr.write("[talkdisk] no result after %ss; state=%s. Check later: src/dev_client.py result %d\n"
                         % (wait, job_state(root, job_id), job_id))
        return 2
    return _print_result(res)


if __name__ == "__main__":
    sys.exit(main())
