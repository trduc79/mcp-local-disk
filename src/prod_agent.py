"""PROD side: run catalog operations and cron schedules requested by DEV.

Only the operations in talkdisk_ops.OPS are accepted (sql.select, file.*, blob.*,
delta.*, powershell.run). Run `python src/talkdisk_ops.py --list-ops` to see them.

Start the agent (in the RDP session that has \\\\tsclient\\Z mapped):

    python src/prod_agent.py --root \\\\tsclient\\Z\\talkdisk
    python src/prod_agent.py --root ... --allow "sql.*,file.*,blob.list,blob.show"   # narrower
    python src/prod_agent.py --root ... --approval off      # no human approval (not recommended)

Human approval (default --approval manual): operations flagged for approval
(powershell.run, plus anything matching --approval-ops) wait until a person on
PROD approves them. The decision and the exact approved content are stored on
PROD's local disk (--approval-dir), never on the shared folder, so DEV cannot
approve its own request or swap the script after approval.

    python src/prod_agent.py approvals             # list waiting requests
    python src/prod_agent.py approve 42            # shows the script, asks to confirm
    python src/prod_agent.py reject 42 --reason "not needed"

Schedules: DEV writes <root>/schedules/<id>.json (5-field cron). This agent fires
them at matching minutes (prod local time, or UTC if tz="utc") until `until`.
Schedules for approval-gated operations need one approval; editing the
schedule's operation or arguments requires approval again. Missed minutes are
skipped, not caught up. DEV can pause a schedule (for a while, or until re-enabled)
through schedules/control/<id>.json; no approval is needed to pause. Run only ONE agent per shared folder.

Secrets live in the prod .env / environment and never in job files.
"""

import argparse
import fnmatch
import getpass
import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv

import talkdisk_common as tc
import talkdisk_cron
import talkdisk_ops
import talkdisk_sql
import talkdisk_update
import talkdisk_version
import talkdisk_web   # PROD dashboard's local snapshot (snapshot_loop)

AGENT_DIR = os.path.dirname(os.path.abspath(__file__))
AGENT_VERSION = talkdisk_version.current(tc.PROJECT_DIR)   # git hash (10 chars); PROD reads src/BUILD_VERSION
STATUS_BY_EXIT = {
    talkdisk_ops.EXIT_OK: "ok",
    talkdisk_ops.EXIT_NOT_MET: "not_met",
    talkdisk_ops.EXIT_REJECTED: "rejected",
    talkdisk_ops.EXIT_CONFIG: "config_error",
    talkdisk_ops.EXIT_RUNTIME: "failed",
}
# Exit code stored in the `finished` marker: 0 = succeeded, anything else = it did not.
FINISH_CODE = {"ok": 0, "not_met": 1, "rejected": 3, "config_error": 4, "failed": 5, "error": 5,
               "expired": 6, "agent_error": 7, "timeout": 124, "cancelled": 130}
QUEUES = ("priority", "normal")
NORMAL_AFTER = 5          # a waiting normal task runs after this many priority tasks since the last normal one
PING_MAX_AGE_SEC = 600    # a request left in ping.json longer than this (e.g. from before a restart) is ignored
MAX_OUTPUT_CHARS = 1_000_000
DEFAULT_TIMEOUT = 3600         # a running job is killed after this many seconds unless its own timeout says otherwise
HEARTBEAT_SEC = 20             # the agent writes a heartbeat this often; DEV treats it as down after 60 s (TALKDISK_AGENT_FRESH_SEC)
QUEUE_TIMEOUT = 6 * 3600      # a job still waiting in a queue after this long finishes as "timeout", never run

load_dotenv()

def log(root, msg):
    line = "%s %s\n" % (tc.utcnow_iso(), msg)
    sys.stdout.write(line)
    sys.stdout.flush()
    with open(os.path.join(root, "agent.log"), "a", encoding="utf-8") as fh:
        fh.write(line)


def content_hash(op, args):
    """Stable fingerprint of what will run; approvals are bound to it."""
    blob = json.dumps({"op": op, "args": args}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def describe(op, args):
    args = args or {}
    if op == "sql.select":
        return "host=%s db=%s query=%r" % (args.get("host"), args.get("database"),
                                          (args.get("query") or "")[:300])
    if op == "powershell.run":
        return "script_sha256=%s len=%d" % (
            hashlib.sha256((args.get("script") or "").encode()).hexdigest()[:16], len(args.get("script") or ""))
    keys = ("path", "account", "container", "name", "prefix")
    return " ".join("%s=%s" % (k, args[k]) for k in keys if args.get(k))


# ------------------------------------------------------------------ execution

def job_env(root, job_id, extra=None):
    env = dict(os.environ)  # secrets stay on prod
    env["TALKDISK_ROOT"] = root
    env["TALKDISK_JOB_ID"] = str(job_id)
    env["PYTHONPATH"] = os.pathsep.join(p for p in (AGENT_DIR, env.get("PYTHONPATH")) if p)
    env["PYTHONIOENCODING"] = "utf-8"
    env.update(extra or {})
    return env


def write_outputs(outdir, result, error=None):
    """Write the OUT files of one job / schedule run: error.json (if it did not succeed), result.json, and
    last of all `finished` holding the exit code, so DEV can treat the marker as "everything is there"."""
    os.makedirs(outdir, exist_ok=True)
    status = result.get("status")
    code = FINISH_CODE.get(status, 1)
    if error is None and status != "ok":
        error = {"status": status, "exit_code": result.get("exit_code"),
                 "error": result.get("error", result.get("error_text"))}
    if error is not None:
        tc.write_json_atomic(os.path.join(outdir, tc.ERROR_FILE), error)
    tc.write_json_atomic(os.path.join(outdir, tc.RESULT_FILE), result)
    tc.log_line(outdir, "FINISHED status=%s code=%d%s" % (status, code, " duration=%ss" % result["duration_sec"]
                                                          if result.get("duration_sec") is not None else ""))
    tc.write_finished(outdir, code)
    return code


def kill_tree(proc):
    """Stop a subprocess and everything it started (az, pwsh, ...). Windows: taskkill /T; POSIX: process group."""
    if proc.poll() is not None:
        return
    try:
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True, timeout=20)
        else:
            os.killpg(proc.pid, signal.SIGTERM)  # started with start_new_session: pgid == pid
            try:
                proc.wait(3)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
    except Exception:  # noqa: BLE001 - last resort: at least the direct child
        try:
            proc.kill()
        except OSError:
            pass


class RunControl:
    """Lets another thread (the ping thread) stop one operation, before or after its process has started."""

    def __init__(self):
        self.event = threading.Event()
        self.proc = None
        self.reason = ""
        self._lock = threading.Lock()

    def attach(self, proc):
        with self._lock:
            self.proc = proc
        if self.event.is_set():
            kill_tree(proc)

    def stop(self, reason=""):
        self.reason = reason or ""
        self.event.set()
        with self._lock:
            proc = self.proc
        if proc is not None:
            kill_tree(proc)


def run_op(job, root, extra_env=None, outdir=None, control=None, default_timeout=DEFAULT_TIMEOUT):
    """Run one catalog operation in a subprocess (isolates hangs and crashes).

    The operation appends progress lines to <outdir>/log.log while it runs (TALKDISK_LOG_FILE).
    `control` (RunControl) lets DEV stop it: the whole process tree is killed and status is "cancelled".
    A job that runs longer than its timeout (job["timeout"], else default_timeout = 60 min) has its whole
    process tree killed and finishes with status "timeout" (exit code 124)."""
    op, args = job.get("op"), job.get("args") or {}
    budget = talkdisk_ops.wait_seconds(op, args)
    # +60s margin only for operations that wait on their own (file.wait, blob.wait, powershell.run)
    timeout = max(int(job.get("timeout") or default_timeout), int(budget) + 60 if budget else 0)
    started, t0 = tc.utcnow_iso(), time.time()
    result = {"op": op, "status": "error", "exit_code": None}
    if outdir:
        extra_env = dict(extra_env or {}, TALKDISK_LOG_FILE=os.path.join(outdir, tc.LOG_FILE))
        fallback = "".join(" (%s from default: %s)" % kv for kv in sorted((job.get("_defaults") or {}).items()))
        tc.log_line(outdir, "RUN op=%s %s%s" % (op, describe(op, args), fallback))
    if control is not None and control.event.is_set():
        result.update(status="cancelled", error={"message": _stopped_message(control, False)})
    else:
        with tc.tempdir() as workdir:  # prod-local, not the share
            path = os.path.join(workdir, "job.json")
            with open(path, "w", encoding="utf-8") as fh:
                json.dump({"op": op, "args": args}, fh)
            kw = {"start_new_session": True} if os.name != "nt" else {
                "creationflags": getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)}
            try:
                proc = subprocess.Popen(
                    [sys.executable, os.path.join(AGENT_DIR, "talkdisk_ops.py"), "--job", path],
                    cwd=workdir, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
                    errors="replace", stdin=subprocess.DEVNULL, env=job_env(root, job.get("id"), extra_env), **kw)
                if control is not None:
                    control.attach(proc)
                try:
                    out, err = proc.communicate(timeout=timeout)
                except subprocess.TimeoutExpired:
                    kill_tree(proc)
                    proc.communicate()
                    raise
                if control is not None and control.event.is_set():
                    result.update(status="cancelled", exit_code=proc.returncode,
                                  error={"message": _stopped_message(control, True)})
                else:
                    result.update(status=STATUS_BY_EXIT.get(proc.returncode, "failed"), exit_code=proc.returncode)
                    for key, text in (("data", out.strip()), ("error", err.strip())):
                        if not text:
                            continue
                        try:
                            result[key] = json.loads(text)
                        except ValueError:
                            result[key + "_text"] = text[:MAX_OUTPUT_CHARS]
            except subprocess.TimeoutExpired:
                result.update(status="timeout", error={"message": "running longer than its timeout: killed after %ds "
                                                                  "(process tree)" % timeout})
                if outdir:
                    tc.log_line(outdir, "TIMEOUT: still running after %ds, killed" % timeout)
            except Exception as exc:  # noqa: BLE001
                result.update(status="error", error={"message": "%s: %s" % (type(exc).__name__, exc)})
    result.update(started_at=started, finished_at=tc.utcnow_iso(), duration_sec=round(time.time() - t0, 3))
    return result


def _stopped_message(control, was_running):
    return "%s on DEV's request%s" % ("cancelled while running (process tree killed; partial effects are possible)"
                                       if was_running else "cancelled before it started",
                                       ": " + control.reason if control.reason else "")


# ------------------------------------------------------------------ approvals

class Approvals:
    """Prod-local approval store: <dir>/<key>.request.json and <key>.decision.json."""

    def __init__(self, path, root=None):
        self.dir = os.path.abspath(os.path.expanduser(path))
        if root and tc.is_inside(self.dir, root):
            raise SystemExit("approval dir must be on prod's local disk, not inside the shared folder")
        os.makedirs(os.path.join(self.dir, "archive"), exist_ok=True)

    def _p(self, key, suffix):
        return os.path.join(self.dir, "%s.%s.json" % (key, suffix))

    def request(self, key, entry):
        if not os.path.exists(self._p(key, "request")):
            tc.write_json_atomic(self._p(key, "request"), entry)

    def get_request(self, key):
        try:
            return tc.read_json(self._p(key, "request"))
        except (FileNotFoundError, ValueError):
            return None

    def decision(self, key):
        try:
            return tc.read_json(self._p(key, "decision"))
        except (FileNotFoundError, ValueError):
            return None

    def decide(self, key, approved, reason=""):
        req = self.get_request(key)
        if req is None:
            raise SystemExit("no pending approval %s" % key)
        if self.decision(key) is not None:
            raise SystemExit("%s already decided" % key)
        d = {"key": key, "approved": bool(approved), "reason": reason, "hash": req["hash"],
             "by": "%s@%s" % (getpass.getuser(), socket.gethostname()), "at": tc.utcnow_iso()}
        tc.write_json_atomic(self._p(key, "decision"), d)
        return d

    def archive(self, key):
        for suffix in ("request", "decision"):
            src = self._p(key, suffix)
            if os.path.exists(src):
                stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
                os.replace(src, os.path.join(self.dir, "archive", "%s.%s.%s.json" % (key, suffix, stamp)))

    def pending(self):
        out = []
        for n in sorted(os.listdir(self.dir)):
            if n.endswith(".request.json"):
                key = n[: -len(".request.json")]
                if self.decision(key) is None:
                    req = self.get_request(key)
                    if req:
                        out.append(req)
        return out


# ------------------------------------------------------------------ the agent

class Agent:
    def __init__(self, root, allow, approval_mode, approval_ops, approvals, approval_timeout, max_days,
                 job_timeout=DEFAULT_TIMEOUT, queue_timeout=QUEUE_TIMEOUT):
        self.root = root
        self.allow = allow
        self.approval_mode = approval_mode
        self.approval_ops = approval_ops
        self.approvals = approvals
        self.approval_timeout = approval_timeout
        self.max_days = max_days
        self.job_timeout = job_timeout      # default run time limit of a job
        self.queue_timeout = queue_timeout  # default time a job may wait in a queue
        self.jobs = tc.jobs_dir(root)
        self.sched_dir = tc.schedules_dir(root)
        self._sched_cache = {}
        self._known = set()  # job ids already claimed/finished: skip them without touching the share
        self._lock = threading.RLock()  # the ping thread and the job loop share the fields below
        self.current = None             # {"id", "op", "since"} while a job runs
        self._streak = 0                # priority tasks run since the last normal task
        self._queue_of = {}             # job id -> "priority" | "normal" (cache of queue.json / main.json)
        self._runs = {}                 # id (job or schedule) -> RunControl, while it is claimed / running
        self._wait_meta = {}            # job id -> (created_at, queue time limit): read once per waiting job
        self._last_nonce = self._last_answered_nonce()
        self.restart_requested = False  # set after a successful agent.update: main() exits so the launcher relaunches
        self.instance = uuid.uuid4().hex[:8]  # names this process in agents/<instance>.json (see `agents`)
        self.started_at = tc.utcnow_iso()
        self._hb_id = None
        self._hb_last = None            # monotonic time of the last heartbeat written
        self.stop_mode = None           # "graceful" | "now" once an operator asked this agent to exit
        self._stop_at = None            # monotonic time the stop request was first seen

    # -- policy
    def allowed(self, op):
        return any(fnmatch.fnmatchcase(op, p) for p in self.allow)

    def gated(self, op):
        if self.approval_mode != "manual":
            return False
        return talkdisk_ops.needs_approval(op) or any(fnmatch.fnmatchcase(op, p) for p in self.approval_ops)

    def precheck(self, job):
        """Return an error result dict, or None if the job may proceed."""
        op = job.get("op")
        if op not in talkdisk_ops.OPS:
            return {"status": "rejected", "error": {"message": "unknown operation %r" % op}}
        if not self.allowed(op):
            return {"status": "rejected", "error": {"message": "operation %r not allowed on this agent "
                                                               "(--allow %s)" % (op, ",".join(self.allow))}}
        sources = {}
        try:
            job["args"] = talkdisk_ops.validate_job(op, job.get("args"), sources=sources)
            if sources:
                job["_defaults"] = sources  # only for the RUN log line
        except talkdisk_ops.OpMissingInfo as exc:
            return {"status": "rejected", "error": {"message": str(exc), "missing": exc.missing, "ask_user": True}}
        except talkdisk_ops.OpRejected as exc:
            return {"status": "rejected", "error": {"message": str(exc)}}
        except talkdisk_ops.OpConfigError as exc:
            return {"status": "config_error", "error": {"message": str(exc)}}
        return None

    # -- one-off jobs
    def _finish(self, jid, job, result, picked_up_at=None, error=None):
        """Write error.json / result.json, then the `finished` marker, and mark the job done."""
        result = dict({"id": jid, "host": socket.gethostname(), "agent_version": AGENT_VERSION,
                       "picked_up_at": picked_up_at}, **result)
        result["result_written_at"] = tc.utcnow_iso()
        code = write_outputs(tc.id_dir(self.jobs, jid), result, error)
        self._known.add(jid)
        log(self.root, "DONE id=%s op=%s status=%s code=%d" % (jid, (job or {}).get("op"), result["status"], code))

    def _agent_error(self, jid, job, exc, where, picked_up_at=None):
        """The agent itself failed on this job: tell DEV what happened instead of leaving it 'running'."""
        err = {"type": type(exc).__name__, "message": str(exc), "where": where, "host": socket.gethostname(),
               "agent_version": AGENT_VERSION, "at": tc.utcnow_iso(),
               "traceback": "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-4000:]}
        log(self.root, "AGENT ERROR id=%s %s: %s: %s" % (jid, where, err["type"], err["message"]))
        try:
            self._finish(jid, job, {"status": "agent_error", "error": {
                "message": "prod agent failed while %s: %s: %s" % (where, err["type"], err["message"]),
                "traceback": err["traceback"], "details_file": "error.json"}}, picked_up_at, error=err)
        except Exception as exc2:  # noqa: BLE001 - share unreachable: the loop log/last_error still records it
            log(self.root, "AGENT ERROR id=%s could not write the error result: %s: %s" % (
                jid, type(exc2).__name__, exc2))

    # -- queues: a priority queue and a normal queue, FIFO by id inside each
    def _queue_name(self, jid):
        """Queue of a waiting job: queue.json (set by promote/demote) > main.json "queue" > normal."""
        q = self._queue_of.get(jid)
        if q is None:
            q = "normal"
            for name in (tc.QUEUE_FILE, tc.MAIN_FILE):
                try:
                    v = tc.read_json(tc.id_file(self.jobs, jid, name)).get("queue")
                except (FileNotFoundError, ValueError, AttributeError):
                    continue
                if v in QUEUES:
                    q = v
                    break
            self._queue_of[jid] = q
        return q

    def _waiting(self):
        """Ids waiting to run, ascending, as (id, queue). Claimed / finished ids are skipped cheaply."""
        out = []
        for jid in tc.list_ids(self.jobs):
            if jid in self._known:
                continue
            folder = tc.id_dir(self.jobs, jid)
            if tc.read_state(self.jobs, jid) is not None or tc.read_finished(folder) is not None:
                self._known.add(jid)  # claimed or finished already (e.g. awaiting approval)
                continue
            if os.path.exists(os.path.join(folder, tc.MAIN_FILE)):
                if os.path.exists(os.path.join(folder, tc.STOP_FILE)):  # DEV stopped it before it started
                    try:
                        job = tc.read_json(os.path.join(folder, tc.MAIN_FILE))
                    except (FileNotFoundError, ValueError):
                        job = {"id": jid}
                    self._cancel_unstarted(jid, job, "queued")
                    continue
                if self._queue_timed_out(jid):
                    continue
                out.append((jid, self._queue_name(jid)))
        return out

    def _queue_timed_out(self, jid):
        """Finish a job that has waited in a queue longer than its limit (its ttl_sec, else the agent's
        --queue-timeout, 6h) as "timeout" without running it. Returns True if it did."""
        meta = self._wait_meta.get(jid)
        if meta is None:
            try:
                job = tc.read_json(tc.id_file(self.jobs, jid, tc.MAIN_FILE))
                created = tc.parse_iso(job["created_at"]) if job.get("created_at") else None
                limit = float(job.get("ttl_sec") or self.queue_timeout)
            except (FileNotFoundError, ValueError, KeyError, TypeError, AttributeError):
                created, limit = None, self.queue_timeout
            meta = self._wait_meta[jid] = (created, limit)
        created, limit = meta
        if created is None:
            return False
        waited = (datetime.now(timezone.utc) - created).total_seconds()
        if waited <= limit:
            return False
        try:
            job = tc.read_json(tc.id_file(self.jobs, jid, tc.MAIN_FILE))
        except (FileNotFoundError, ValueError):
            job = {"id": jid}
        msg = "waited in the queue for %s (limit %s); not run" % (_dur(waited), _dur(limit))
        tc.log_line(tc.id_dir(self.jobs, jid), "TIMEOUT in queue: " + msg)
        self._finish(jid, job, {"status": "timeout", "error": {"message": msg}})
        log(self.root, "QUEUE TIMEOUT id=%d %s" % (jid, msg))
        return True

    @staticmethod
    def run_order(waiting, streak):
        """Order in which waiting jobs run if nothing new arrives. Priority first; a normal job goes next
        when the priority queue is empty, or after NORMAL_AFTER priority jobs since the last normal one."""
        prio = [j for j, q in waiting if q == "priority"]
        norm = [j for j, q in waiting if q != "priority"]
        order = []
        while prio or norm:
            if prio and (not norm or streak < NORMAL_AFTER):
                order.append(prio.pop(0))
                streak += 1
            else:
                order.append(norm.pop(0))
                streak = 0
        return order

    def process_inbox(self):
        while True:
            with self._lock:  # choose AND claim under the lock: a stop/promote from the ping thread cannot race
                waiting = self._waiting()
                if not waiting or self.stop_mode:  # asked to exit: finish what runs, take nothing new
                    return
                jid = self.run_order(waiting, self._streak)[0]
                from_priority = self._queue_name(jid) == "priority"
                picked = self._claim(jid)
            self.process_one(jid, picked)  # re-pick after every job: promote/demote requests apply to the next one
            with self._lock:
                self._streak = self._streak + 1 if from_priority else 0

    def _claim(self, jid):
        picked = tc.utcnow_iso()
        tc.write_state(self.jobs, jid, "running", picked_up_at=picked, host=socket.gethostname())
        tc.log_line(tc.id_dir(self.jobs, jid), "PICKED UP by %s (agent %s)" % (socket.gethostname(), AGENT_VERSION))
        self._known.add(jid)
        self._runs[jid] = RunControl()
        return picked

    def set_queue(self, jid, queue):
        """Promote (priority) or demote (normal) a job that is still waiting. Returns the new state."""
        if queue not in QUEUES:
            raise ValueError("queue must be one of %s" % ", ".join(QUEUES))
        with self._lock:
            st = tc.chan_state(self.jobs, jid)
            if st != "queued":
                raise ValueError("task %d is %s; only a waiting (queued) task can change queue" % (jid, st))
            tc.write_json_atomic(tc.id_file(self.jobs, jid, tc.QUEUE_FILE),
                                 {"queue": queue, "at": tc.utcnow_iso(), "by": "dev"})
            self._queue_of[jid] = queue
            tc.log_line(tc.id_dir(self.jobs, jid), "QUEUE moved to %s queue" % queue)
            log(self.root, "QUEUE id=%d -> %s" % (jid, queue))
            return self._queue_info(jid)

    def stop_task(self, jid, reason=""):
        """DEV asked to stop a task: kill it if it is running, cancel it if it is still waiting or waiting for
        approval. A finished task cannot be stopped. Returns what was done."""
        with self._lock:
            ctl = self._runs.get(jid)
            if ctl is not None:
                tc.log_line(tc.id_dir(self.jobs, jid) if os.path.isdir(tc.id_dir(self.jobs, jid))
                            else tc.id_dir(self.sched_dir, jid), "STOP requested by DEV%s" % (": " + reason if reason else ""))
                log(self.root, "STOP id=%d requested (running)%s" % (jid, ": " + reason if reason else ""))
                ctl.stop(reason)
                return {"id": jid, "was": "running", "result": "stop requested; the process tree is killed and "
                        "the task finishes with status cancelled (exit code 130)"}
            st = tc.chan_state(self.jobs, jid)
            if st in ("queued", "awaiting_approval"):
                try:
                    job = tc.read_json(tc.id_file(self.jobs, jid, tc.MAIN_FILE))
                except (FileNotFoundError, ValueError):
                    job = {"id": jid}
                self._cancel_unstarted(jid, job, st, reason)
                return {"id": jid, "was": st, "result": "cancelled; it will not run (status cancelled, exit code 130)"}
            if st == "finished":
                raise ValueError("task %d already finished (exit code %s)" % (jid, tc.read_finished(tc.id_dir(self.jobs, jid))))
            if os.path.exists(tc.id_file(self.sched_dir, jid, tc.MAIN_FILE)):
                raise ValueError("schedule %d is not running a task right now; to keep it from running again use "
                                 "prod_schedule_disable or prod_schedule_remove" % jid)
            raise ValueError("unknown task id %d" % jid)

    def _stop_reason(self, jid, fallback=""):
        """Reason from DEV's stop.json (the incoming marker), else the one given in the ping."""
        try:
            return str(tc.read_json(tc.id_file(self.jobs, jid, tc.STOP_FILE)).get("reason") or fallback)
        except (FileNotFoundError, ValueError, AttributeError):
            return fallback

    def _cancel_unstarted(self, jid, job, was, reason=""):
        """Finish a task that never ran (waiting, or waiting for approval) as cancelled. Logs, state and
        result files are written as for any other task."""
        reason = reason or self._stop_reason(jid)
        tc.log_line(tc.id_dir(self.jobs, jid), "CANCELLED before it started (was %s)%s" % (
            was, ": " + reason if reason else ""))
        self._finish(jid, job, {"status": "cancelled", "error": {
            "message": "cancelled before it started on DEV's request%s" % (": " + reason if reason else "")}},
            (tc.read_state(self.jobs, jid) or {}).get("picked_up_at"))
        if was == "awaiting_approval":
            self.approvals.archive("job-%d" % jid)
        log(self.root, "STOP id=%d cancelled (%s)" % (jid, was))

    def _queue_info(self, jid):
        with self._lock:
            waiting = self._waiting()
            order = self.run_order(waiting, self._streak)
            return {"queue": self._queue_name(jid),
                    "position": order.index(jid) + 1 if jid in order else None,
                    "ahead": order[:order.index(jid)] if jid in order else None,
                    "priority_waiting": len([1 for _, q in waiting if q == "priority"]),
                    "normal_waiting": len([1 for _, q in waiting if q != "priority"])}

    # -- ping / pong: DEV writes ping.json, this agent answers in pong.json (see background_tick)
    def _last_answered_nonce(self):
        try:
            return tc.read_json(os.path.join(self.root, tc.PONG_FILE)).get("nonce")
        except (FileNotFoundError, ValueError, OSError):
            return None

    def heartbeat(self, force=False):
        """Write a heartbeat every HEARTBEAT_SEC (env TALKDISK_HEARTBEAT_SEC); calls in between do nothing.
        The background thread ticks every second, so this is what sets the real rate."""
        try:
            every = float(os.environ.get("TALKDISK_HEARTBEAT_SEC") or HEARTBEAT_SEC)
        except ValueError:
            every = HEARTBEAT_SEC
        if not force and self._hb_last is not None and time.monotonic() - self._hb_last < every:
            return
        self._hb_last = time.monotonic()
        now = tc.utcnow_iso()
        if self._hb_id is None:      # continue after the highest id on disk (DEV may have cleaned the rest)
            ids = tc.heartbeat_ids(self.root)
            self._hb_id = ids[-1] if ids else 0
        self._hb_id += 1
        try:
            tc.write_heartbeat(self.root, self._hb_id, "%s %s layout=%d instance=%s pid=%d\n" % (
                now, socket.gethostname(), tc.LAYOUT_VERSION, self.instance, os.getpid()))
            log(self.root, "HEARTBEAT written id=%d instance=%s (next in %ss)" % (self._hb_id, self.instance, every))
        except OSError as e:
            log(self.root, "HEARTBEAT write failed (will try the next id): %s" % e)
        self.register(now)

    def register(self, now=None, status=None):
        """agents/<instance>.json: this process, rewritten every tick. Several fresh files = duplicate agents."""
        with self._lock:
            cur = dict(self.current) if self.current else None
        os.makedirs(tc.agents_dir(self.root), exist_ok=True)
        tc.write_json_atomic(tc.agent_file(self.root, self.instance), {
            "instance": self.instance, "pid": os.getpid(), "host": socket.gethostname(),
            "user": getpass.getuser(), "agent_version": AGENT_VERSION, "layout": tc.LAYOUT_VERSION,
            "started_at": self.started_at, "heartbeat": now or tc.utcnow_iso(), "running": cur,
            "status": status or ("stopping" if self.stop_mode else "running"), "stop_mode": self.stop_mode,
            "cwd": os.getcwd(), "python": sys.executable})

    def unregister(self):
        for f in (tc.agent_file(self.root, self.instance), tc.agent_stop_file(self.root, self.instance)):
            try:
                os.remove(f)
            except OSError:
                pass

    def check_stop_request(self):
        """agents/<instance>.stop.json (from DEV or `stop-agent`): exit gracefully (finish the running job) or
        now (kill it). If an exit "now" has not happened within 30 s the process is ended outright."""
        try:
            req = tc.read_json(tc.agent_stop_file(self.root, self.instance))
        except (FileNotFoundError, ValueError):
            return
        mode = "now" if req.get("mode") == "now" else "graceful"
        if self.stop_mode is None or (mode == "now" and self.stop_mode != "now"):
            first = self.stop_mode is None
            self.stop_mode = mode
            self._stop_at = time.monotonic()
            log(self.root, "STOP AGENT instance=%s mode=%s by=%s" % (self.instance, mode, req.get("by")))
            if mode == "now":
                with self._lock:
                    for ctl in list(self._runs.values()):
                        ctl.stop("agent %s stopped by %s" % (self.instance, req.get("by") or "an operator"))
            if first:
                self.register()
        if mode == "now" and time.monotonic() - self._stop_at > 30:
            log(self.root, "EXIT agent %s did not stop in 30 s: ending the process" % self.instance)
            self.unregister()
            os._exit(1)

    def background_tick(self):
        """Heartbeat and ping answering. Runs on its own thread so DEV still gets a pong (and the heartbeat
        stays fresh) while a long job occupies the main loop."""
        self.heartbeat()
        self.check_stop_request()
        if self.stop_mode:
            return  # an agent that is leaving must not answer pings or run schedules: its replacement does
        self.handle_ping()
        self.enforce_stop_files()

    def enforce_stop_files(self):
        """stop.json (written by DEV in the job's incoming folder) is authoritative: kill the running job if
        it appears, even when the ping that usually accompanies it was lost.
        A scheduled run has its own marker, schedules/<id>/stop.json (dashboard "force stop"): kill the run
        that is going now and delete the marker, so it never hits a later run."""
        with self._lock:
            cur = self.current
            if cur and cur.get("schedule"):
                sid = cur["id"]
                ctl = self._runs.get(sid)
                stop_p = tc.id_file(self.sched_dir, sid, tc.STOP_FILE)
                if ctl is not None and not ctl.event.is_set() and os.path.exists(stop_p):
                    try:
                        req = tc.read_json(stop_p)
                    except (FileNotFoundError, ValueError):
                        req = {}
                    reason = str((req or {}).get("reason") or "force stopped from the dashboard")
                    log(self.root, "STOP schedule=%s run force stopped by %s" % (sid, (req or {}).get("by")))
                    ctl.stop(reason)
                    try:
                        os.remove(stop_p)
                    except OSError:
                        pass
                return
            jid = cur["id"] if cur and not cur.get("schedule") else None
            ctl = self._runs.get(jid) if jid is not None else None
            if ctl is None or ctl.event.is_set():
                return
            if os.path.exists(tc.id_file(self.jobs, jid, tc.STOP_FILE)):
                reason = self._stop_reason(jid)
                tc.log_line(tc.id_dir(self.jobs, jid), "STOP requested by DEV (stop.json)%s" % (
                    ": " + reason if reason else ""))
                log(self.root, "STOP id=%d requested via stop.json" % jid)
                ctl.stop(reason)

    def handle_ping(self):
        try:
            req = tc.read_json(os.path.join(self.root, tc.PING_FILE))
        except (FileNotFoundError, ValueError):
            return
        nonce = req.get("nonce") if isinstance(req, dict) else None
        if not nonce or nonce == self._last_nonce:
            return
        self._last_nonce = nonce
        try:
            age = (datetime.now(timezone.utc) - tc.parse_iso(req["asked_at"])).total_seconds()
        except (KeyError, ValueError, TypeError):
            age = 0
        if age > PING_MAX_AGE_SEC:
            log(self.root, "PING ignored (asked %ds ago)" % age)
            return
        action = req.get("action")
        ans = {"nonce": nonce, "action": action, "ok": True, "host": socket.gethostname(),
               "agent_version": AGENT_VERSION, "layout": tc.LAYOUT_VERSION, "answered_at": tc.utcnow_iso()}
        try:
            with self._lock:
                cur = dict(self.current) if self.current else None
            if action == "ping":
                waiting = self._waiting()
                ans.update(pong=True, running=cur,
                           priority_waiting=len([1 for _, q in waiting if q == "priority"]),
                           normal_waiting=len([1 for _, q in waiting if q != "priority"]),
                           priority_streak=self._streak)
            elif action == "status":
                ans.update(self._task_status(int(req["id"]), cur))
            elif action in ("promote", "demote", "set_queue"):
                queue = {"promote": "priority", "demote": "normal"}.get(action) or req.get("queue")
                ans.update(id=int(req["id"]), **self.set_queue(int(req["id"]), queue))
            elif action == "stop":
                ans.update(self.stop_task(int(req["id"]), str(req.get("reason") or "")))
            else:
                raise ValueError("unknown action %r (ping, status, promote, demote, stop)" % action)
        except (ValueError, KeyError, TypeError) as exc:
            ans.update(ok=False, error="%s: %s" % (type(exc).__name__, exc))
        tc.write_json_atomic(os.path.join(self.root, tc.PONG_FILE), ans)
        log(self.root, "PING %s id=%s ok=%s" % (action, req.get("id"), ans["ok"]))

    def _task_status(self, jid, cur):
        """What this agent knows about task `jid` (a job or a schedule)."""
        folder = tc.id_dir(self.jobs, jid)
        if os.path.exists(os.path.join(folder, tc.MAIN_FILE)):
            st = tc.chan_state(self.jobs, jid)
            out = {"id": jid, "kind": "job", "state": st, "log_tail": tc.tail_log(folder, 1)}
            started = (tc.read_state(self.jobs, jid) or {}).get("picked_up_at")
            if st == "queued":
                out.update(self._queue_info(jid))
            elif st == "running" and started:
                out["running_for_sec"] = round((datetime.now(timezone.utc) - tc.parse_iso(started)).total_seconds())
                out["is_current"] = bool(cur and cur.get("id") == jid)
            elif st == "awaiting_approval":
                out["hint"] = "a person on prod must run `python src/prod_agent.py approve %d`" % jid
            elif st == "finished":
                out["finish_code"] = tc.read_finished(folder)
                try:
                    out["result_status"] = tc.read_json(os.path.join(folder, tc.RESULT_FILE)).get("status")
                except (FileNotFoundError, ValueError):
                    pass
            return out
        sfolder = tc.id_dir(self.sched_dir, jid)
        if os.path.exists(os.path.join(sfolder, tc.MAIN_FILE)):
            st = self._sched_state(jid) or {}
            out = {"id": jid, "kind": "schedule", "state": st.get("status", "pending"),
                   "next_run": st.get("next_run"), "last_run_at": st.get("last_run_at"),
                   "last_status": st.get("last_status"), "run_count": st.get("run_count")}
            if st.get("last_error"):
                out["last_error"] = st["last_error"]
            return out
        raise ValueError("unknown task id %d" % jid)

    def process_one(self, jid, picked):
        """Run a job that process_inbox has claimed (state running)."""
        job = {"id": jid}
        try:
            try:
                job = tc.read_json(tc.id_file(self.jobs, jid, tc.MAIN_FILE))
            except Exception as exc:  # noqa: BLE001
                return self._finish(jid, {}, {"status": "error",
                                              "error": {"message": "bad job file: %s" % exc}}, picked)
            if job.get("id") != jid:
                return self._finish(jid, job, {"status": "error",
                                               "error": {"message": "id does not match folder name"}}, picked)
            if _expired(job):
                return self._finish(jid, job, {"status": "timeout", "error": {
                    "message": "waited in the queue longer than its limit (ttl_sec); not run"}}, picked)
            err = self.precheck(job)
            if err:
                return self._finish(jid, job, err, picked)
            op, args = job["op"], job["args"]
            if self.gated(op):
                key = "job-%d" % jid
                # The authoritative copy stays on prod; request.json on the share is for display only.
                self.approvals.request(key, {
                    "key": key, "kind": "job", "id": jid, "op": op, "args": args,
                    "hash": content_hash(op, args), "note": job.get("note"),
                    "submitted_by": job.get("submitted_by"), "requested_at": tc.utcnow_iso(),
                    "picked_up_at": picked, "timeout": job.get("timeout")})
                with self._lock:
                    self._runs.pop(jid, None)
                    tc.write_state(self.jobs, jid, "awaiting_approval", picked_up_at=picked)
                tc.log_line(tc.id_dir(self.jobs, jid), "WAITING for approval on prod (python src/prod_agent.py approve %d)" % jid)
                log(self.root, "APPROVAL NEEDED id=%s op=%s %s by=%s note=%r" % (
                    jid, op, describe(op, args), job.get("submitted_by"), job.get("note", "")))
                return
            log(self.root, "RUN  id=%s op=%s %s by=%s note=%r" % (
                jid, op, describe(op, args), job.get("submitted_by"), job.get("note", "")))
            self._run_claimed(jid, job, picked)
        except Exception as exc:  # noqa: BLE001
            self._agent_error(jid, job, exc, "running the job", picked)
        finally:
            with self._lock:
                self._runs.pop(jid, None)

    def _run_claimed(self, jid, job, picked, extra=None):
        with self._lock:
            ctl = self._runs.setdefault(jid, RunControl())
            self.current = {"id": jid, "op": job.get("op"), "since": picked}
        try:
            result = run_op(job, self.root, outdir=tc.id_dir(self.jobs, jid), control=ctl,
                            default_timeout=self.job_timeout)
        finally:
            with self._lock:
                self.current = None
        result.update(extra or {})
        self._finish(jid, job, result, picked)
        if job.get("op") == "agent.update" and result.get("status") == "ok" and \
                (result.get("data") or {}).get("restart"):
            self.restart_requested = True  # the result is already on the share; main() exits after this pass
            log(self.root, "RESTART requested by agent.update id=%s" % jid)

    def process_approvals(self):
        for req in list(self._approval_requests("job")):
            key, jid = req["key"], req["id"]
            try:
                self._process_approval(req, key, jid)
            except Exception as exc:  # noqa: BLE001
                self._agent_error(jid, {"id": jid, "op": req.get("op")}, exc, "handling the approval",
                                  req.get("picked_up_at"))
                self.approvals.archive(key)

    def _process_approval(self, req, key, jid):
        run = None
        with self._lock:  # decide under the lock so a stop request cannot race with starting the run
            if tc.chan_state(self.jobs, jid) != "awaiting_approval":
                self.approvals.archive(key)  # cancelled meanwhile
                return
            if os.path.exists(tc.id_file(self.jobs, jid, tc.STOP_FILE)):  # DEV stopped it while it waited
                self._cancel_unstarted(jid, {"id": jid, "op": req.get("op")}, "awaiting_approval")
                return
            d = self.approvals.decision(key)
            share_job = {"id": jid, "op": req["op"], "note": req.get("note"),
                         "submitted_by": req.get("submitted_by")}
            picked = req.get("picked_up_at")
            if d is None:
                age = (datetime.now(timezone.utc) - tc.parse_iso(req["requested_at"])).total_seconds()
                if age > self.approval_timeout:
                    self._finish(jid, share_job, {
                        "status": "expired", "approval": {"decision": "expired",
                                                          "requested_at": req["requested_at"], "at": tc.utcnow_iso()},
                        "error": {"message": "not approved within %ds" % self.approval_timeout}}, picked)
                    self.approvals.archive(key)
                return
            approval = {"decision": "approved" if d["approved"] else "rejected", "by": d["by"], "at": d["at"],
                        "requested_at": req["requested_at"], "reason": d.get("reason") or None}
            if not d["approved"]:
                self._finish(jid, share_job, {
                    "status": "rejected", "approval": approval,
                    "error": {"message": "rejected on prod by %s: %s" % (d["by"], d.get("reason") or "")}}, picked)
            elif d["hash"] != req["hash"] or content_hash(req["op"], req["args"]) != req["hash"]:
                self._finish(jid, share_job, {
                    "status": "rejected", "approval": approval,
                    "error": {"message": "approved content does not match; not run"}}, picked)
            else:
                log(self.root, "RUN  id=%s op=%s approved_by=%s" % (jid, req["op"], d["by"]))
                tc.write_state(self.jobs, jid, "running", picked_up_at=picked, host=socket.gethostname())
                self._runs[jid] = RunControl()
                tc.log_line(tc.id_dir(self.jobs, jid), "APPROVED by %s" % d["by"])
                run = (dict(share_job, args=req["args"], timeout=req.get("timeout")), picked, approval)
            if run is None:
                self.approvals.archive(key)
                return
        job, picked, approval = run  # the (possibly long) run happens outside the lock
        try:
            self._run_claimed(jid, job, picked, {"approval": approval})
        finally:
            with self._lock:
                self._runs.pop(jid, None)
        self.approvals.archive(key)

    def _approval_requests(self, kind):
        for req in self.approvals.pending() + self._decided_requests():
            if req.get("kind") == kind:
                yield req

    def _decided_requests(self):
        out = []
        for n in os.listdir(self.approvals.dir):
            if n.startswith("job-") and n.endswith(".decision.json"):
                req = self.approvals.get_request(n[: -len(".decision.json")])
                if req:
                    out.append(req)
        return out

    def recover(self):
        """Jobs left 'running' by a crashed agent are reported, not re-run."""
        for jid in tc.list_ids(self.jobs):
            st = tc.read_state(self.jobs, jid)
            if st and st.get("state") == "running" and tc.read_finished(tc.id_dir(self.jobs, jid)) is None:
                self._finish(jid, {"id": jid}, {
                    "status": "error", "error": {"message": "agent restarted while job was running; not re-run"}},
                    st.get("picked_up_at"))
                log(self.root, "RECOVER id=%s" % jid)

    # -- schedules
    def _sched_state_path(self, sid):
        return tc.id_file(self.sched_dir, sid, tc.STATE_FILE)

    def _sched_state(self, sid):
        try:
            return tc.read_json(self._sched_state_path(sid))
        except (FileNotFoundError, ValueError):
            return None

    def _sched_write(self, sid, state):
        os.makedirs(tc.id_dir(self.sched_dir, sid), exist_ok=True)
        tc.write_json_atomic(self._sched_state_path(sid), state)

    @staticmethod
    def _now(tz):
        return datetime.now(timezone.utc).replace(tzinfo=None) if tz == "utc" else datetime.now()

    def _sched_check(self, sid, sched):
        if sched.get("id") != sid:
            return None, "id does not match folder name"
        if talkdisk_ops.is_one_off(sched.get("op")):
            return None, "operation %r cannot run from a schedule" % sched.get("op")
        err = self.precheck(sched)
        if err:
            return None, err["error"]["message"]
        if sched.get("tz", "local") not in ("local", "utc"):
            return None, "tz must be 'local' or 'utc'"
        try:
            cron = talkdisk_cron.Cron(sched.get("cron"))
            talkdisk_cron.validate(cron.expr)
        except talkdisk_cron.CronError as exc:
            return None, "bad cron: %s" % exc
        try:
            created, until = tc.parse_iso(sched["created_at"]), tc.parse_iso(sched["until"])
        except (KeyError, ValueError, TypeError):
            return None, "created_at and until (ISO dates) are required"
        try:
            if int(sched.get("max_runs", 0)) < 0:
                raise ValueError
        except (TypeError, ValueError):
            return None, "max_runs must be 0 or a positive integer"
        if until - created > timedelta(days=self.max_days):
            return None, "until is more than %d days after created_at (agent limit)" % self.max_days
        return cron, None

    def process_schedules(self):
        if not os.path.isdir(self.sched_dir):
            return
        seen = set()
        for sid in tc.list_ids(self.sched_dir):
            main_p = tc.id_file(self.sched_dir, sid, tc.MAIN_FILE)
            sched_p = tc.id_file(self.sched_dir, sid, tc.SCHEDULE_FILE)  # written last by DEV: the commit
            if not (os.path.exists(main_p) and os.path.exists(sched_p)):
                continue  # DEV removed the definition (or has not finished writing it)
            seen.add(sid)
            try:
                mtime = (os.path.getmtime(main_p), os.path.getmtime(sched_p))
                cached = self._sched_cache.get(sid)
                if cached and cached[0] == mtime:
                    _, sched, cron = cached
                else:
                    sched = dict(tc.read_json(main_p), **tc.read_json(sched_p))  # main.json = what, schedule.json = when
                    cron, reason = self._sched_check(sid, sched)
                    self._sched_cache[sid] = (mtime, sched, cron)
                    if cron is None:
                        self._sched_write(sid, {"id": sid, "status": "rejected", "error": reason,
                                                "checked_at": tc.utcnow_iso()})
                        log(self.root, "SCHED REJECT id=%s %s" % (sid, reason))
                        continue
                if cron is not None:
                    self._sched_tick(sid, sched, cron)
            except FileNotFoundError:
                continue
            except Exception as exc:  # noqa: BLE001
                self._sched_error(sid, exc)
        for sid in list(self._sched_cache):
            if sid not in seen:
                del self._sched_cache[sid]
                state = self._sched_state(sid) or {"id": sid}
                if state.get("status") not in ("removed", "rejected"):
                    state.update(status="removed", removed_at=tc.utcnow_iso(), next_run=None)
                    self._sched_write(sid, state)
                    log(self.root, "SCHED REMOVED id=%s" % sid)
                key = "schedule-%d" % sid
                if self.approvals.get_request(key):
                    self.approvals.archive(key)

    def _sched_pause(self, sid):
        """The active pause switch for a schedule (DEV writes schedules/control/<id>.json), or None.

        Unreadable switch files fail safe: the schedule stays paused."""
        path = tc.id_file(self.sched_dir, sid, tc.CONTROL_FILE)
        try:
            ctl = tc.read_json(path)
        except FileNotFoundError:
            return None
        except ValueError:
            return {"until": None, "by": "?", "reason": "unreadable control file"}
        if not ctl.get("disabled"):
            return None
        until = ctl.get("until")
        if until:
            try:
                if datetime.now(timezone.utc) >= tc.parse_iso(until):
                    return None
            except ValueError:
                until = None
        return {"until": until, "by": ctl.get("set_by"), "reason": ctl.get("reason", "")}

    def _sched_error(self, sid, exc):
        """A schedule tick failed inside the agent: log it and put it in the schedule's state for DEV."""
        err = {"at": tc.utcnow_iso(), "type": type(exc).__name__, "message": str(exc),
               "traceback": "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-2000:]}
        log(self.root, "SCHED ERROR id=%s %s: %s" % (sid, err["type"], err["message"]))
        try:
            state = self._sched_state(sid) or {"id": sid}
            state["last_error"] = err
            self._sched_write(sid, state)
        except Exception:  # noqa: BLE001 - share unreachable; the log line above is all we can do
            pass

    def _sched_approved(self, sid, sched):
        """True if a gated schedule has a matching approval; registers a request if not."""
        key = "schedule-%d" % sid
        h = content_hash(sched["op"], sched["args"])
        req = self.approvals.get_request(key)
        if req is not None and req["hash"] != h:  # schedule edited: old approval no longer applies
            self.approvals.archive(key)
            req = None
            log(self.root, "SCHED CHANGED id=%s approval reset" % sid)
        if req is None:
            self.approvals.request(key, {
                "key": key, "kind": "schedule", "id": sid, "op": sched["op"], "args": sched["args"],
                "hash": h, "cron": sched.get("cron"), "tz": sched.get("tz"), "until": sched.get("until"),
                "note": sched.get("note"), "submitted_by": sched.get("submitted_by"),
                "requested_at": tc.utcnow_iso()})
            log(self.root, "APPROVAL NEEDED schedule=%s op=%s %s cron=%r" % (
                sid, sched["op"], describe(sched["op"], sched["args"]), sched.get("cron")))
            return False, None
        d = self.approvals.decision(key)
        if d is None:
            return False, None
        if not d["approved"] or d["hash"] != h:
            return False, d
        return True, d

    def _sched_tick(self, sid, sched, cron):
        tz = sched.get("tz", "local")
        now = self._now(tz)
        minute = now.strftime("%Y-%m-%dT%H:%M")
        state = self._sched_state(sid)
        if state is None or state.get("status") in ("rejected", "removed"):
            state = {"id": sid, "status": "active", "op": sched["op"], "cron": cron.expr, "tz": tz,
                     "registered_minute": minute, "last_fired_minute": None,
                     "run_count": 0, "last_status": None, "last_run_at": None}
            log(self.root, "SCHED ADD id=%s cron=%r tz=%s op=%s %s until=%s note=%r" % (
                sid, cron.expr, tz, sched["op"], describe(sched["op"], sched["args"]),
                sched.get("until"), sched.get("note", "")))
        if datetime.now(timezone.utc) > tc.parse_iso(sched["until"]):
            if state.get("status") != "expired":
                state.update(status="expired", next_run=None)
                self._sched_write(sid, state)
                log(self.root, "SCHED EXPIRED id=%s" % sid)
            return
        if state.get("status") == "completed":     # run limit reached: no next run, never starts over
            try:    # drop any stale rearm request from older dashboards
                os.remove(tc.id_file(self.sched_dir, sid, tc.REARM_FILE))
            except OSError:
                pass
            return
        pause = self._sched_pause(sid)
        if pause is not None:
            if state.get("status") != "disabled" or state.get("disabled_until") != pause["until"]:
                state.update(status="disabled", disabled_until=pause["until"], next_run=None)
                self._sched_write(sid, state)
                log(self.root, "SCHED DISABLED id=%s until=%s by=%s reason=%r" % (
                    sid, pause["until"] or "enabled", pause["by"], pause["reason"]))
            try:    # a paused schedule does not run: drop a pending retry rather than fire it on resume
                os.remove(tc.id_file(self.sched_dir, sid, tc.RETRY_FILE))
            except OSError:
                pass
            return
        if state.get("status") == "disabled":
            state.pop("disabled_until", None)
            log(self.root, "SCHED RESUMED id=%s (missed runs are not caught up)" % sid)
        approval = None
        if self.gated(sched["op"]):
            ok, d = self._sched_approved(sid, sched)
            if not ok:
                if d is not None and not d["approved"]:
                    state.update(status="rejected", error="rejected on prod by %s: %s" % (d["by"], d.get("reason")))
                else:
                    state["status"] = "awaiting_approval"
                state["next_run"] = None
                self._sched_write(sid, state)
                return
            approval = {"by": d["by"], "at": d["at"]}
        state["status"] = "active"
        if not state.get("next_run"):   # new schedule, or just resumed from a pause (which clears it)
            state["next_run"] = cron.next_after(self._now(tz)).strftime("%Y-%m-%dT%H:%M") + (
                "Z" if tz == "utc" else " (prod local)")
            self._sched_write(sid, state)
        due = (cron.matches(now) and minute != state.get("last_fired_minute")
               and minute > state.get("registered_minute", ""))
        retry_p = tc.id_file(self.sched_dir, sid, tc.RETRY_FILE)    # dashboard "Retry": one extra run right now
        retry = os.path.exists(retry_p)
        if retry:
            try:
                os.remove(retry_p)
            except OSError:
                pass
        if due or retry:
            if due:
                state["last_fired_minute"] = minute
            self._sched_write(sid, state)  # record before running: never double-fire
            log(self.root, "SCHED RUN id=%s minute=%s op=%s%s" % (sid, minute, sched["op"],
                                                                  "" if due else " (retry from dashboard)"))
            run_name = minute.replace("-", "").replace(":", "") + ("" if due else "r" + now.strftime("%S"))
            run_dir = os.path.join(tc.id_dir(self.sched_dir, sid), "runs", run_name)
            os.makedirs(run_dir, exist_ok=True)
            try:    # a stop marker left from before this run must not kill it
                os.remove(tc.id_file(self.sched_dir, sid, tc.STOP_FILE))
            except OSError:
                pass
            ctl = RunControl()
            with self._lock:
                self._runs[sid] = ctl
                self.current = {"id": sid, "op": sched["op"], "since": tc.utcnow_iso(), "schedule": True}
            try:
                res = run_op(dict(sched, id=sid), self.root,
                             {"TALKDISK_SCHEDULE_ID": str(sid), "TALKDISK_SCHEDULE_MINUTE": minute},
                             outdir=run_dir, control=ctl, default_timeout=self.job_timeout)
            finally:
                with self._lock:
                    self._runs.pop(sid, None)
                    self.current = None
            res.update(schedule_id=sid, scheduled_minute=minute, host=socket.gethostname(),
                       agent_version=AGENT_VERSION)
            if approval:
                res["approval"] = approval
            write_outputs(run_dir, res)
            state.update(run_count=state.get("run_count", 0) + 1, last_status=res["status"],
                         last_run_at=res["finished_at"],
                         succeeded_count=state.get("succeeded_count", 0) + (res["status"] == "ok"))
            log(self.root, "SCHED DONE id=%s minute=%s status=%s" % (sid, minute, res["status"]))
            max_runs = int(sched.get("max_runs", 0))
            counted = (state["succeeded_count"] - state.get("succ_base", 0)) if sched.get("count_succeeded_only") \
                else (state["run_count"] - state.get("count_base", 0))
            if max_runs > 0 and counted >= max_runs:
                state.update(status="completed", next_run=None)
                self._sched_write(sid, state)
                log(self.root, "SCHED COMPLETED id=%s after %d %srun(s)" % (
                    sid, counted, "successful " if sched.get("count_succeeded_only") else ""))
                return
        state["next_run"] = cron.next_after(self._now(tz)).strftime("%Y-%m-%dT%H:%M") + (
            "Z" if tz == "utc" else " (prod local)")
        self._sched_write(sid, state)


def _background_loop(agent, interval=1.0):
    while True:
        try:
            agent.background_tick()
        except Exception as exc:  # noqa: BLE001 - never let the ping thread die
            log_loop_error(agent.root, exc)
        time.sleep(interval)


def log_loop_error(root, exc):
    """Log an error the main loop hit, and leave agent.last_error.json so DEV (prod_status) can see it."""
    try:
        log(root, "ERROR loop: %s: %s" % (type(exc).__name__, exc))
        tc.write_json_atomic(os.path.join(root, "agent.last_error.json"), {
            "at": tc.utcnow_iso(), "host": socket.gethostname(), "agent_version": AGENT_VERSION,
            "type": type(exc).__name__, "message": str(exc),
            "traceback": "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-4000:]})
    except OSError:
        pass  # share unreachable: nothing more we can do


def _dur(sec):
    sec = int(sec)
    return "%dh%02dm" % (sec // 3600, sec % 3600 // 60) if sec >= 3600 else "%dm%02ds" % (sec // 60, sec % 60)


def _expired(job):
    created, ttl = job.get("created_at"), job.get("ttl_sec")
    if not created or not ttl:
        return False
    return (datetime.now(timezone.utc) - tc.parse_iso(created)).total_seconds() > float(ttl)


# ------------------------------------------------------------------------ CLI

def _show_request(req):
    print("=" * 72)
    print("%s  op=%s  submitted_by=%s  requested_at=%s" % (
        req["key"], req["op"], req.get("submitted_by"), req.get("requested_at")))
    if req.get("kind") == "schedule":
        print("schedule: cron=%r tz=%s until=%s" % (req.get("cron"), req.get("tz"), req.get("until")))
    if req.get("note"):
        print("note: %s" % req["note"])
    args = dict(req["args"])
    script = args.pop("script", None)
    if args:
        print("args: %s" % json.dumps(args, ensure_ascii=False))
    if script is not None:
        print("----- script (sha256 %s) -----" % hashlib.sha256(script.encode()).hexdigest()[:16])
        print(script)
        print("----- end of script -----")


def _resolve_key(approvals, ident):
    if ident.startswith(("job-", "schedule-")):
        return ident
    matches = [r["key"] for r in approvals.pending() if str(r["id"]) == ident]
    if len(matches) != 1:
        raise SystemExit("no single pending request with id %s (pending: %s)" % (
            ident, ", ".join(r["key"] for r in approvals.pending()) or "none"))
    return matches[0]


def approval_cli(argv):
    ap = argparse.ArgumentParser(prog="prod_agent.py", description="Review requests waiting for approval")
    ap.add_argument("--approval-dir", default=os.path.join("~", ".talkdisk", "approvals"))
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("approvals", help="list requests waiting for approval")
    p = sub.add_parser("approve"); p.add_argument("id"); p.add_argument("--yes", action="store_true")
    p = sub.add_parser("reject"); p.add_argument("id"); p.add_argument("--reason", default="")
    a = ap.parse_args(argv)
    approvals = Approvals(a.approval_dir)
    if a.cmd == "approvals":
        pend = approvals.pending()
        if not pend:
            print("nothing waiting for approval")
        for req in pend:
            _show_request(req)
        return 0
    key = _resolve_key(approvals, a.id)
    req = approvals.get_request(key)
    if req is None:
        raise SystemExit("no pending request %s" % key)
    if a.cmd == "approve":
        _show_request(req)
        if not a.yes:
            if not sys.stdin.isatty():
                raise SystemExit("refusing to approve non-interactively without --yes")
            if input("Type 'approve' to run this on PROD: ").strip() != "approve":
                print("not approved")
                return 1
        d = approvals.decide(key, True)
    else:
        d = approvals.decide(key, False, a.reason)
    print(json.dumps(d, indent=2))
    return 0


# ------------------------------------------------------------- which agents are running (agents / stop-agent / kill)

AGENT_CLI_WORDS = ("approvals", "approve", "reject", "agents", "stop-agent", "kill")


def local_agent_processes():
    """prod_agent.py main-loop processes on THIS machine, found in the OS process list (so agents from code that
    predates the agents/ registry show up too). [{pid, ppid, cmdline}], this process and CLI calls excluded."""
    procs = []
    try:
        if os.name == "nt":
            ps = ("Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'prod_agent' } | "
                  "Select-Object ProcessId,ParentProcessId,CommandLine | ConvertTo-Json -Compress")
            out = subprocess.run(["powershell", "-NoProfile", "-Command", ps], capture_output=True, text=True,
                                 timeout=60).stdout.strip()
            rows = json.loads(out) if out else []
            rows = [rows] if isinstance(rows, dict) else rows
            procs = [{"pid": r["ProcessId"], "ppid": r["ParentProcessId"], "cmdline": r.get("CommandLine") or ""}
                     for r in rows]
        else:
            out = subprocess.run(["ps", "-eo", "pid=,ppid=,args="], capture_output=True, text=True, timeout=30).stdout
            for line in out.splitlines():
                parts = line.split(None, 2)
                if len(parts) == 3 and parts[0].isdigit() and parts[1].isdigit():
                    procs.append({"pid": int(parts[0]), "ppid": int(parts[1]), "cmdline": parts[2]})
    except (OSError, ValueError, subprocess.SubprocessError):
        return []
    keep = []
    for p in procs:
        words = p["cmdline"].replace('"', " ").split()
        if p["pid"] == os.getpid() or not any(w.endswith("prod_agent.py") for w in words):
            continue
        if any(w in AGENT_CLI_WORDS for w in words) or not any(w.lower().endswith("python.exe") or "python" in
                                                               os.path.basename(w).lower() for w in words):
            continue
        keep.append(p)
    # a venv launcher stub and the real interpreter share one command line: keep the child (its pid is the one
    # the agent registers)
    pids = {p["pid"] for p in keep}
    return [p for p in keep if not any(q["ppid"] == p["pid"] and q["cmdline"] == p["cmdline"] for q in keep)
            or p["pid"] not in pids]


def kill_pid(pid):
    if os.name == "nt":
        subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True, timeout=20)
    else:
        os.kill(pid, signal.SIGTERM)


def agents_report(root):
    """Registry entries (what each agent says about itself) next to the OS processes on this machine."""
    reg = tc.list_agents(root)
    here = socket.gethostname()
    procs = {p["pid"]: p for p in local_agent_processes()}
    rows = []
    for a in reg:
        mine = a.get("host") == here
        rows.append(dict(a, local=mine, process_found=(a.get("pid") in procs) if mine else None))
    registered = {a.get("pid") for a in reg if a.get("host") == here}
    unregistered = [p for pid, p in procs.items() if pid not in registered]
    return {"this_host": here, "agents": rows, "unregistered_local_processes": unregistered,
            "fresh_agents": len([a for a in reg if a["alive"]]) + len(unregistered)}


def agent_cli(argv):
    ap = argparse.ArgumentParser(prog="prod_agent.py", description="Which agents run on this shared folder, and stop extras")
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("agents", help="list running agents (registry + local processes); more than one = duplicates")
    p = sub.add_parser("stop-agent", help="ask one agent instance to exit (it finishes its running job unless --now)")
    p.add_argument("instance")
    p.add_argument("--now", action="store_true", help="kill the running job too")
    p.add_argument("--wait", type=float, default=20)
    p = sub.add_parser("kill", help="end an agent process on THIS machine by pid (for one that ignores stop-agent, "
                                    "or an old version without the registry)")
    p.add_argument("pid", type=int)
    p.add_argument("--yes", action="store_true")
    a = ap.parse_args(argv)
    root = tc.resolve_root(a.root)
    tc.ensure_layout(root)
    if a.cmd == "agents":
        rep = agents_report(root)
        print("%d agent(s) running on %s (this machine: %s)%s" % (
            rep["fresh_agents"], root, rep["this_host"], "   <-- MORE THAN ONE: stop the extras" if rep["fresh_agents"] > 1 else ""))
        for x in rep["agents"]:
            run = x.get("running")
            print("  %-8s pid=%-6s %-14s %-9s v%s started %s hb %ss ago%s%s" % (
                x["instance"], x.get("pid"), x.get("host"), "alive" if x["alive"] else "STALE",
                x.get("agent_version"), x.get("started_at"), x["age_sec"],
                " running job #%s %s" % (run.get("id"), run.get("op")) if run else "",
                " [stop requested: %s]" % x.get("stop_mode") if x.get("stopping") else ""))
        for p in rep["unregistered_local_processes"]:
            print("  UNREGISTERED pid=%-6s %s   (old agent version, or cannot write the share)" % (p["pid"], p["cmdline"][:150]))
        if not rep["agents"] and not rep["unregistered_local_processes"]:
            print("  none")
        return 0
    if a.cmd == "stop-agent":
        try:
            tc.request_agent_stop(root, a.instance, "now" if a.now else "graceful", getpass.getuser())
        except ValueError as exc:
            raise SystemExit(str(exc))
        print("stop requested for %s (%s); waiting up to %ds..." % (a.instance, "now" if a.now else "graceful", a.wait))
        deadline = time.time() + a.wait
        while time.time() < deadline:
            if not os.path.exists(tc.agent_file(root, a.instance)):
                print("agent %s has exited" % a.instance)
                return 0
            time.sleep(0.5)
        print("agent %s is still running (a busy job is finished first; use --now, or `kill <pid>` on its machine)" % a.instance)
        return 1
    procs = {p["pid"]: p for p in local_agent_processes()}
    if a.pid not in procs:
        raise SystemExit("pid %d is not a prod_agent.py process on this machine (see `agents`)" % a.pid)
    print("will end pid %d: %s" % (a.pid, procs[a.pid]["cmdline"][:200]))
    print("a job it is running is NOT finished: the next agent start reports it as error (not re-run)")
    if not a.yes:
        if not sys.stdin.isatty():
            raise SystemExit("refusing to kill non-interactively without --yes")
        if input("Type 'kill' to end it: ").strip() != "kill":
            print("not killed")
            return 1
    kill_pid(a.pid)
    for x in tc.list_agents(root, forget_old=False):
        if x.get("pid") == a.pid and x.get("host") == socket.gethostname():
            for f in (tc.agent_file(root, x["instance"]), tc.agent_stop_file(root, x["instance"])):
                try:
                    os.remove(f)
                except OSError:
                    pass
    log(root, "KILL pid=%d by %s" % (a.pid, getpass.getuser()))
    print("ended pid %d" % a.pid)
    return 0


def main(argv=None):
    talkdisk_sql._ensure_env()  # always load .env (real environment variables win)
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] in ("agents", "stop-agent", "kill") or (
            len(argv) > 2 and argv[0] == "--root" and argv[2] in ("agents", "stop-agent", "kill")):
        return agent_cli(argv)
    if argv and argv[0] in ("approvals", "approve", "reject") or (
            len(argv) > 2 and argv[0] == "--approval-dir" and argv[2] in ("approvals", "approve", "reject")):
        return approval_cli(argv)

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--interval", type=float, default=2.0, help="poll interval seconds")
    ap.add_argument("--allow", default="*",
                    help="comma-separated operation patterns to accept, e.g. 'sql.*,file.*' (default: all)")
    ap.add_argument("--approval", choices=["manual", "off"], default="manual",
                    help="manual: approval-flagged ops (powershell.run) wait for a person on prod")
    ap.add_argument("--approval-ops", default="",
                    help="extra op patterns that need approval in manual mode, e.g. 'blob.break_lease'")
    ap.add_argument("--approval-dir", default=os.path.join("~", ".talkdisk", "approvals"),
                    help="prod-LOCAL folder for approval requests/decisions")
    ap.add_argument("--approval-timeout", type=int, default=3600,
                    help="reject a waiting one-off job after this many seconds")
    ap.add_argument("--job-timeout", type=int, default=DEFAULT_TIMEOUT,
                    help="kill a running job after this many seconds unless the job sets its own timeout (default 3600)")
    ap.add_argument("--queue-timeout", type=int, default=QUEUE_TIMEOUT,
                    help="a job waiting in a queue longer than this (or its own ttl_sec) finishes as timeout "
                         "without running (default 21600 = 6h)")
    ap.add_argument("--no-schedules", action="store_true", help="ignore cron schedules from dev")
    ap.add_argument("--max-schedule-days", type=int, default=30)
    ap.add_argument("--once", action="store_true", help="one pass, then exit")
    a = ap.parse_args(argv)

    root = tc.resolve_root(a.root)
    tc.ensure_layout(root)
    allow = tuple(p.strip() for p in a.allow.split(",") if p.strip())
    agent = Agent(root, allow, a.approval,
                  tuple(p.strip() for p in a.approval_ops.split(",") if p.strip()),
                  Approvals(a.approval_dir, root), a.approval_timeout, a.max_schedule_days,
                  a.job_timeout, a.queue_timeout)
    log(root, "START instance=%s pid=%d host=%s allow=%s approval=%s schedules=%s ops=%d" % (
        agent.instance, os.getpid(), socket.gethostname(), ",".join(allow), a.approval, "off" if a.no_schedules else "on",
        len([o for o in talkdisk_ops.OPS if agent.allowed(o)])))
    global _AGENT
    _AGENT = agent
    agent.recover()
    if not a.once:
        agent.heartbeat(force=True)   # first beat before the snapshot thread's first pass, so the dashboard never starts 'down'
        threading.Thread(target=_background_loop, args=(agent,), daemon=True, name="talkdisk-ping").start()
        threading.Thread(target=talkdisk_web.snapshot_loop, args=(root,), daemon=True, name="talkdisk-snapshot").start()
    while True:
        try:
            if a.once:
                agent.background_tick()
            agent.process_inbox()
            agent.process_approvals()
            if not a.no_schedules and not agent.stop_mode:
                agent.process_schedules()
        except Exception as exc:  # noqa: BLE001 - keep the agent alive (e.g. share blip)
            log_loop_error(root, exc)
        if a.once:
            break
        if agent.stop_mode:
            log(root, "EXIT agent %s stopped on request (%s)" % (agent.instance, agent.stop_mode))
            agent.unregister()
            return 0
        if agent.restart_requested:
            log(root, "EXIT %d: restarting to run the updated code" % talkdisk_update.RESTART_EXIT_CODE)
            return talkdisk_update.RESTART_EXIT_CODE
        time.sleep(a.interval)
    return 0


_AGENT = None   # the running Agent, for the Ctrl+C message


def on_ctrl_c(agent):
    """Ctrl+C on prod: say which job is being stopped (console and agent.log), kill its process tree so it does
    not keep running unseen, and leave. The job is reported as failed by the next start (recover())."""
    if agent is None:
        return 130
    # Called from the signal handler, before the main thread unwinds (current is cleared then). The handler runs
    # on the main thread, which may hold the lock right now: take it with a timeout instead of waiting forever.
    got = agent._lock.acquire(timeout=1)
    try:
        cur = dict(agent.current) if agent.current else None
        ctls = list(agent._runs.values())
    finally:
        if got:
            agent._lock.release()
    if cur:
        kind = "schedule" if cur.get("schedule") else "job"
        msg = "Ctrl+C: stopping %s #%s (%s), running since %s" % (kind, cur.get("id"), cur.get("op"), cur.get("since"))
    else:
        msg = "Ctrl+C: no job is running; stopping the agent"
    print("\n[talkdisk] " + msg, flush=True)
    try:
        log(agent.root, "CTRL+C agent=%s: %s" % (agent.instance, msg))
        for ctl in ctls:
            ctl.stop("Ctrl+C on prod")
        agent.unregister()
    except Exception:  # noqa: BLE001 - leaving anyway
        pass
    return 130


def _sigint(signum, frame):
    on_ctrl_c(_AGENT)
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGINT, _sigint)
    try:
        rc = main()
    except KeyboardInterrupt:
        rc = 130
    sys.exit(rc)
