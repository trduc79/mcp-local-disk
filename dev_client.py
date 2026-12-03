"""DEV side: request catalog operations and cron schedules from PROD.

    export TALKDISK_ROOT=/mnt/c/talkdisk
    python dev_client.py ops                                   # the catalog

    python dev_client.py run sql.select host=sqlprod01 database=Reporting "query=SELECT TOP 5 * FROM dbo.Txs"
    python dev_client.py run file.list 'path=D:\\landing' pattern=*.csv
    python dev_client.py run file.wait 'path=D:\\landing\\done.flag' timeout_sec=900
    python dev_client.py run blob.show account=myacct container=raw name=2026/12/03/txs.parquet
    python dev_client.py run blob.parquet account=myacct container=raw name=x.parquet rows=10
    python dev_client.py run powershell.run -f script.ps1      # waits for approval on prod
    python dev_client.py submit blob.list account=myacct container=raw prefix=2026/  # no wait
    python dev_client.py result 42 --wait 60
    python dev_client.py status

    python dev_client.py schedule add "*/15 * * * *" file.exists 'path=D:\\landing\\*.csv' --days 7
    python dev_client.py schedule list | runs 43 | remove 43
    python dev_client.py schedule disable 43 --for 12h     # or --until ISO; omit both = until enable
    python dev_client.py schedule enable 43

Arguments are key=value (values parsed as JSON when possible, else text), or
--args '{"json": "object"}'. For powershell.run, -f FILE / -c CODE sets `script`.
Exit code of run/result: 0 ok, 1 otherwise, 2 no result yet.
"""

import argparse
import getpass
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone

import talkdisk_common as tc
import talkdisk_cron
import talkdisk_metrics
import talkdisk_ops


def _validate_dev(op, args):
    """Same rules as prod, except allowlists that only exist in the prod .env."""
    return talkdisk_ops.validate_job(op, args, prod_config=False)


def submit(root, op, args=None, timeout=600, ttl=3600, note="", db=None):
    args = _validate_dev(op, args or {})
    budget = talkdisk_ops.wait_seconds(op, args)
    timeout = max(int(timeout), int(budget) + 60)
    if talkdisk_ops.needs_approval(op):
        ttl = max(int(ttl), 3600)
    tc.ensure_layout(root)
    user, created = getpass.getuser(), tc.utcnow_iso()
    job_id = tc.next_job_id(root, tc.resolve_db(db), op, note, user, created,
                            extra=talkdisk_metrics.submission_columns("job", op, args, timeout, int(ttl)))
    job = {"id": job_id, "op": op, "args": args, "timeout": timeout, "ttl_sec": int(ttl),
           "note": note, "submitted_by": user, "created_at": created}
    tc.write_json_atomic(os.path.join(root, "inbox", tc.job_name(job_id)), job)
    return job_id


def get_result(root, job_id, wait=0.0, poll=1.0, db=None):
    path = os.path.join(root, "outbox", tc.job_name(job_id))
    deadline = time.time() + wait
    while True:
        if os.path.exists(path):
            res = tc.read_json(path)
            try:  # record timings as soon as dev sees the result
                talkdisk_metrics.sync(root, db)
            except Exception:  # noqa: BLE001 - metrics must never break result delivery
                pass
            return res
        if time.time() >= deadline:
            return None
        time.sleep(poll)


def job_state(root, job_id):
    name = tc.job_name(job_id)
    if os.path.exists(os.path.join(root, "outbox", name)):
        return "finished"
    for sub, state in (("pending_approval", "awaiting_approval (a person on prod must run "
                                            "`python prod_agent.py approve %d`)" % job_id),
                       ("running", "running"), ("inbox", "queued"), ("done", "done-no-result")):
        if os.path.exists(os.path.join(root, sub, name)):
            return state
    return "unknown"


def agent_status(root):
    hb = os.path.join(root, "agent.heartbeat")
    info = {"root": root}
    try:
        with open(hb, "r", encoding="utf-8") as fh:
            ts, _, host = fh.read().strip().partition(" ")
        age = (datetime.now(timezone.utc) - tc.parse_iso(ts)).total_seconds()
        info.update(agent_host=host, heartbeat=ts, heartbeat_age_sec=round(age, 1), agent_alive=age < 30)
    except FileNotFoundError:
        info.update(agent_alive=False, heartbeat=None)
    for sub in tc.SUBDIRS + ("pending_approval",):
        d = os.path.join(root, sub)
        info[sub] = len([n for n in os.listdir(d) if n.endswith(".json")]) if os.path.isdir(d) else 0
    sdir = tc.schedules_dir(root)
    info["schedules"] = len([n for n in os.listdir(sdir) if n.endswith(".json")]) if os.path.isdir(sdir) else 0
    return info


# ------------------------------------------------------------------ schedules

def schedule_add(root, cron, op, args=None, days=7, tz="local", timeout=600, note="", db=None):
    expr = talkdisk_cron.validate(cron)
    if tz not in ("local", "utc"):
        raise ValueError("tz must be 'local' (prod machine time) or 'utc'")
    if not 0 < float(days) <= 366:
        raise ValueError("days must be between 0 and 366 (prod agent default limit is 30)")
    args = _validate_dev(op, args or {})
    timeout = max(int(timeout), int(talkdisk_ops.wait_seconds(op, args)) + 60)
    tc.ensure_layout(root)
    user, now = getpass.getuser(), datetime.now(timezone.utc)
    created = now.isoformat(timespec="seconds")
    sid = tc.next_job_id(root, tc.resolve_db(db), "schedule:" + op, note, user, created,
                         extra=talkdisk_metrics.submission_columns("schedule", op, args, timeout, cron=expr))
    sched = {"id": sid, "op": op, "args": args, "cron": expr, "tz": tz, "timeout": timeout,
             "note": note, "submitted_by": user, "created_at": created,
             "until": (now + timedelta(days=float(days))).isoformat(timespec="seconds")}
    tc.write_json_atomic(os.path.join(tc.schedules_dir(root), tc.job_name(sid)), sched)
    return sid


def schedule_remove(root, sid):
    try:
        os.remove(os.path.join(tc.schedules_dir(root), tc.job_name(sid)))
        removed = True
    except FileNotFoundError:
        removed = False
    try:
        os.remove(os.path.join(tc.schedule_control_dir(root), tc.job_name(sid)))
    except FileNotFoundError:
        pass
    return removed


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
    return os.path.exists(os.path.join(tc.schedules_dir(root), tc.job_name(sid)))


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
    tc.write_json_atomic(os.path.join(tc.schedule_control_dir(root), tc.job_name(sid)), ctl)
    return ctl


def schedule_enable(root, sid):
    """Re-enable a paused schedule. Returns True if it had a pause switch."""
    try:
        os.remove(os.path.join(tc.schedule_control_dir(root), tc.job_name(sid)))
        return True
    except FileNotFoundError:
        if not _schedule_exists(root, sid):
            raise ValueError("schedule %s not found" % sid)
        return False


def schedule_pause_info(root, sid, now=None):
    """The active pause for a schedule as {'until': iso|None, 'set_at', 'set_by', 'reason'}, or None."""
    try:
        ctl = tc.read_json(os.path.join(tc.schedule_control_dir(root), tc.job_name(sid)))
    except (FileNotFoundError, ValueError):
        return None
    if not ctl.get("disabled"):
        return None
    if ctl.get("until") and tc.parse_iso(ctl["until"]) <= (now or datetime.now(timezone.utc)):
        return None  # timed pause has elapsed
    return {k: ctl.get(k) for k in ("until", "set_at", "set_by", "reason")}


def schedule_list(root):
    sdir = tc.schedules_dir(root)
    if not os.path.isdir(sdir):
        return []
    names = {n for n in os.listdir(sdir) if n.endswith(".json") and tc.id_from_name(n) is not None}
    names |= {n for n in os.listdir(os.path.join(sdir, "state")) if n.endswith(".json")}
    out = []
    for name in sorted(names):
        item = {"id": tc.id_from_name(name)}
        try:
            s = tc.read_json(os.path.join(sdir, name))
            args = dict(s.get("args") or {})
            if "script" in args:
                args["script"] = args["script"][:200]
            item.update(op=s.get("op"), args=args, cron=s.get("cron"), tz=s.get("tz"),
                        note=s.get("note"), until=s.get("until"))
        except FileNotFoundError:
            item["definition"] = "removed"
        except ValueError:
            item["definition"] = "unreadable"
        try:
            st = tc.read_json(os.path.join(sdir, "state", name))
            item.update({k: st.get(k) for k in ("status", "next_run", "last_run_at", "last_status",
                                                 "run_count", "error")})
            if st.get("status") == "awaiting_approval":
                item["hint"] = "a person on prod must run `python prod_agent.py approve %s`" % item["id"]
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
    d = os.path.join(tc.schedules_dir(root), "runs", "%0*d" % (tc.ID_WIDTH, int(sid)))
    if not os.path.isdir(d):
        return []
    runs = []
    for n in sorted(x for x in os.listdir(d) if x.endswith(".json"))[-int(limit):]:
        try:
            runs.append(tc.read_json(os.path.join(d, n)))
        except (FileNotFoundError, ValueError):
            pass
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
    p.add_argument("--timeout", type=int, default=600, help="max run time on prod (s)")
    p.add_argument("--note", default="", help="why; recorded in the prod audit log")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--db", help="local SQLite job-ID DB (or env %s)" % tc.DB_ENV)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("ops", help="list the operations prod accepts")
    for name in ("run", "submit"):
        p = sub.add_parser(name)
        _add_op_args(p)
        p.add_argument("--ttl", type=int, default=3600, help="discard if not started within (s)")
        if name == "run":
            p.add_argument("--wait", type=float, default=None, help="max seconds to wait (default timeout+60)")
    p = sub.add_parser("result"); p.add_argument("id", type=int); p.add_argument("--wait", type=float, default=0)
    sub.add_parser("status")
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
                sid = schedule_add(root, a.cron, a.op, args, a.days, a.tz, a.timeout, a.note, a.db)
                now = datetime.now() if a.tz == "local" else datetime.now(timezone.utc).replace(tzinfo=None)
                out = {"id": sid, "cron": talkdisk_cron.validate(a.cron),
                       "next_run_estimate": talkdisk_cron.Cron(a.cron).next_after(now).isoformat()}
                if talkdisk_ops.needs_approval(a.op):
                    out["note"] = "needs approval on prod: python prod_agent.py approve %d" % sid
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
    except (ValueError, talkdisk_cron.CronError) as exc:  # OpRejected is a ValueError
        sys.stderr.write("[talkdisk] %s: %s\n" % (type(exc).__name__, exc))
        return 2

    sys.stderr.write("[talkdisk] submitted id=%d\n" % job_id)
    if talkdisk_ops.needs_approval(a.op):
        sys.stderr.write("[talkdisk] %s needs approval on prod if the agent runs with --approval manual: "
                         "python prod_agent.py approve %d\n" % (a.op, job_id))
    if a.cmd == "submit":
        print(job_id)
        return 0
    wait = a.wait if a.wait is not None else max(a.timeout, talkdisk_ops.wait_seconds(a.op, args)) + 60
    res = get_result(root, job_id, wait=wait, db=a.db)
    if res is None:
        sys.stderr.write("[talkdisk] no result after %ss; state=%s. Check later: dev_client.py result %d\n"
                         % (wait, job_state(root, job_id), job_id))
        return 2
    return _print_result(res)


if __name__ == "__main__":
    sys.exit(main())
