"""PROD side: run catalog operations and cron schedules requested by DEV.

Only the operations in talkdisk_ops.OPS are accepted (sql.select, file.*, blob.*,
delta.*, powershell.run). Run `python talkdisk_ops.py --list-ops` to see them.

Start the agent (in the RDP session that has \\\\tsclient\\Z mapped):

    python prod_agent.py --root \\\\tsclient\\Z\\talkdisk
    python prod_agent.py --root ... --allow "sql.*,file.*,blob.list,blob.show"   # narrower
    python prod_agent.py --root ... --approval off      # no human approval (not recommended)

Human approval (default --approval manual): operations flagged for approval
(powershell.run, plus anything matching --approval-ops) wait until a person on
PROD approves them. The decision and the exact approved content are stored on
PROD's local disk (--approval-dir), never on the shared folder, so DEV cannot
approve its own request or swap the script after approval.

    python prod_agent.py approvals             # list waiting requests
    python prod_agent.py approve 42            # shows the script, asks to confirm
    python prod_agent.py reject 42 --reason "not needed"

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
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

import talkdisk_common as tc
import talkdisk_cron
import talkdisk_ops

AGENT_DIR = os.path.dirname(os.path.abspath(__file__))
AGENT_VERSION = "0.4.0"
STATUS_BY_EXIT = {
    talkdisk_ops.EXIT_OK: "ok",
    talkdisk_ops.EXIT_NOT_MET: "not_met",
    talkdisk_ops.EXIT_REJECTED: "rejected",
    talkdisk_ops.EXIT_CONFIG: "config_error",
    talkdisk_ops.EXIT_RUNTIME: "failed",
}
MAX_OUTPUT_CHARS = 1_000_000
DEFAULT_TIMEOUT = 600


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


def run_op(job, root, extra_env=None):
    """Run one catalog operation in a subprocess (isolates hangs and crashes)."""
    op, args = job.get("op"), job.get("args") or {}
    budget = talkdisk_ops.wait_seconds(op, args)
    timeout = max(int(job.get("timeout") or DEFAULT_TIMEOUT), int(budget) + 60)
    started, t0 = tc.utcnow_iso(), time.time()
    result = {"op": op, "status": "error", "exit_code": None}
    with tempfile.TemporaryDirectory() as workdir:  # prod-local, not the share
        path = os.path.join(workdir, "job.json")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({"op": op, "args": args}, fh)
        try:
            proc = subprocess.run(
                [sys.executable, os.path.join(AGENT_DIR, "talkdisk_ops.py"), "--job", path],
                cwd=workdir, capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=timeout, stdin=subprocess.DEVNULL, env=job_env(root, job.get("id"), extra_env))
            result.update(status=STATUS_BY_EXIT.get(proc.returncode, "failed"), exit_code=proc.returncode)
            out, err = proc.stdout.strip(), proc.stderr.strip()
            for key, text in (("data", out), ("error", err)):
                if not text:
                    continue
                try:
                    result[key] = json.loads(text)
                except ValueError:
                    result[key + "_text"] = text[:MAX_OUTPUT_CHARS]
        except subprocess.TimeoutExpired:
            result.update(status="timeout", error={"message": "killed after %ds" % timeout})
        except Exception as exc:  # noqa: BLE001
            result.update(status="error", error={"message": "%s: %s" % (type(exc).__name__, exc)})
    result.update(started_at=started, finished_at=tc.utcnow_iso(), duration_sec=round(time.time() - t0, 3))
    return result


# ------------------------------------------------------------------ approvals

class Approvals:
    """Prod-local approval store: <dir>/<key>.request.json and <key>.decision.json."""

    def __init__(self, path, root=None):
        self.dir = os.path.abspath(os.path.expanduser(path))
        if root and os.path.commonpath([self.dir, os.path.abspath(root)]) == os.path.abspath(root):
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
    def __init__(self, root, allow, approval_mode, approval_ops, approvals, approval_timeout, max_days):
        self.root = root
        self.allow = allow
        self.approval_mode = approval_mode
        self.approval_ops = approval_ops
        self.approvals = approvals
        self.approval_timeout = approval_timeout
        self.max_days = max_days
        self.sched_dir = tc.schedules_dir(root)
        self._sched_cache = {}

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
        try:
            job["args"] = talkdisk_ops.validate_job(op, job.get("args"))
        except talkdisk_ops.OpRejected as exc:
            return {"status": "rejected", "error": {"message": str(exc)}}
        except talkdisk_ops.OpConfigError as exc:
            return {"status": "config_error", "error": {"message": str(exc)}}
        return None

    # -- one-off jobs
    def _finish(self, name, src_sub, job, result, picked_up_at=None):
        job_id = tc.id_from_name(name)
        result = dict({"id": job_id, "host": socket.gethostname(), "agent_version": AGENT_VERSION,
                       "picked_up_at": picked_up_at}, **result)
        result["result_written_at"] = tc.utcnow_iso()
        tc.write_json_atomic(os.path.join(self.root, "outbox", name), result)
        job["processed_at"] = tc.utcnow_iso()
        job["result_status"] = result["status"]
        src = os.path.join(self.root, src_sub, name)
        try:
            tc.write_json_atomic(src, job)
            os.replace(src, os.path.join(self.root, "done", name))  # mark as run
        except OSError:
            tc.write_json_atomic(os.path.join(self.root, "done", name), job)
        log(self.root, "DONE id=%s op=%s status=%s" % (job_id, job.get("op"), result["status"]))

    def process_inbox(self):
        pending = sorted(n for n in os.listdir(os.path.join(self.root, "inbox"))
                         if n.endswith(".json") and tc.id_from_name(n) is not None)
        for name in pending:  # sequential, lowest ID first
            self.process_one(name)

    def process_one(self, name):
        inbox = os.path.join(self.root, "inbox", name)
        running = os.path.join(self.root, "running", name)
        try:
            os.replace(inbox, running)  # claim
        except FileNotFoundError:
            return
        picked = tc.utcnow_iso()
        job_id = tc.id_from_name(name)
        try:
            job = tc.read_json(running)
        except Exception as exc:  # noqa: BLE001
            return self._finish(name, "running", {}, {"status": "error",
                                                      "error": {"message": "bad job file: %s" % exc}}, picked)
        if job.get("id") != job_id:
            return self._finish(name, "running", job, {"status": "error",
                                                       "error": {"message": "id does not match filename"}}, picked)
        if _expired(job):
            return self._finish(name, "running", job, {"status": "expired",
                                                       "error": {"message": "older than its ttl; not run"}}, picked)
        err = self.precheck(job)
        if err:
            return self._finish(name, "running", job, err, picked)
        op, args = job["op"], job["args"]
        if self.gated(op):
            key = "job-%d" % job_id
            # Keep the authoritative copy on prod; the share copy is for display only.
            self.approvals.request(key, {
                "key": key, "kind": "job", "id": job_id, "op": op, "args": args,
                "hash": content_hash(op, args), "note": job.get("note"),
                "submitted_by": job.get("submitted_by"), "requested_at": tc.utcnow_iso(),
                "picked_up_at": picked, "timeout": job.get("timeout")})
            os.replace(running, os.path.join(self.root, "pending_approval", name))
            log(self.root, "APPROVAL NEEDED id=%s op=%s %s by=%s note=%r" % (
                job_id, op, describe(op, args), job.get("submitted_by"), job.get("note", "")))
            return
        log(self.root, "RUN  id=%s op=%s %s by=%s note=%r" % (
            job_id, op, describe(op, args), job.get("submitted_by"), job.get("note", "")))
        self._finish(name, "running", job, run_op(job, self.root), picked)

    def process_approvals(self):
        for req in list(self._approval_requests("job")):
            key, job_id = req["key"], req["id"]
            name = tc.job_name(job_id)
            d = self.approvals.decision(key)
            share_job = {"id": job_id, "op": req["op"], "note": req.get("note"),
                         "submitted_by": req.get("submitted_by")}
            picked = req.get("picked_up_at")
            if d is None:
                age = (datetime.now(timezone.utc) - tc.parse_iso(req["requested_at"])).total_seconds()
                if age > self.approval_timeout:
                    self._finish(name, "pending_approval", share_job, {
                        "status": "expired", "approval": {"decision": "expired", "requested_at": req["requested_at"],
                                                          "at": tc.utcnow_iso()},
                        "error": {"message": "not approved within %ds" % self.approval_timeout}}, picked)
                    self.approvals.archive(key)
                continue
            approval = {"decision": "approved" if d["approved"] else "rejected", "by": d["by"], "at": d["at"],
                        "requested_at": req["requested_at"], "reason": d.get("reason") or None}
            if not d["approved"]:
                self._finish(name, "pending_approval", share_job, {
                    "status": "rejected", "approval": approval,
                    "error": {"message": "rejected on prod by %s: %s" % (d["by"], d.get("reason") or "")}}, picked)
            elif d["hash"] != req["hash"] or content_hash(req["op"], req["args"]) != req["hash"]:
                self._finish(name, "pending_approval", share_job, {
                    "status": "rejected", "approval": approval,
                    "error": {"message": "approved content does not match; not run"}}, picked)
            else:
                log(self.root, "RUN  id=%s op=%s approved_by=%s" % (job_id, req["op"], d["by"]))
                job = dict(share_job, args=req["args"], timeout=req.get("timeout"))
                result = run_op(job, self.root)
                result["approval"] = approval
                self._finish(name, "pending_approval", share_job, result, picked)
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
        """Jobs left in running/ by a crashed agent are reported, not re-run."""
        for name in sorted(os.listdir(os.path.join(self.root, "running"))):
            if name.endswith(".json") and tc.id_from_name(name) is not None:
                self._finish(name, "running", {"id": tc.id_from_name(name)}, {
                    "status": "error", "error": {"message": "agent restarted while job was running; not re-run"}})
                log(self.root, "RECOVER id=%s" % tc.id_from_name(name))

    # -- schedules
    def _sched_state_path(self, sid):
        return os.path.join(self.sched_dir, "state", tc.job_name(sid))

    def _sched_state(self, sid):
        try:
            return tc.read_json(self._sched_state_path(sid))
        except (FileNotFoundError, ValueError):
            return None

    def _sched_write(self, sid, state):
        tc.write_json_atomic(self._sched_state_path(sid), state)

    @staticmethod
    def _now(tz):
        return datetime.now(timezone.utc).replace(tzinfo=None) if tz == "utc" else datetime.now()

    def _sched_check(self, sid, sched):
        if sched.get("id") != sid:
            return None, "id does not match filename"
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
        if until - created > timedelta(days=self.max_days):
            return None, "until is more than %d days after created_at (agent limit)" % self.max_days
        return cron, None

    def process_schedules(self):
        if not os.path.isdir(self.sched_dir):
            return
        seen = set()
        for name in sorted(os.listdir(self.sched_dir)):
            sid = tc.id_from_name(name)
            if sid is None or not name.endswith(".json"):
                continue
            seen.add(sid)
            path = os.path.join(self.sched_dir, name)
            try:
                mtime = os.path.getmtime(path)
                cached = self._sched_cache.get(sid)
                if cached and cached[0] == mtime:
                    _, sched, cron = cached
                else:
                    sched = tc.read_json(path)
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
                log(self.root, "SCHED ERROR id=%s %s: %s" % (sid, type(exc).__name__, exc))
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
        path = os.path.join(tc.schedule_control_dir(self.root), tc.job_name(sid))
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
        pause = self._sched_pause(sid)
        if pause is not None:
            if state.get("status") != "disabled" or state.get("disabled_until") != pause["until"]:
                state.update(status="disabled", disabled_until=pause["until"], next_run=None)
                self._sched_write(sid, state)
                log(self.root, "SCHED DISABLED id=%s until=%s by=%s reason=%r" % (
                    sid, pause["until"] or "enabled", pause["by"], pause["reason"]))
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
        due = (cron.matches(now) and minute != state.get("last_fired_minute")
               and minute > state.get("registered_minute", ""))
        if due:
            state["last_fired_minute"] = minute
            self._sched_write(sid, state)  # record before running: never double-fire
            log(self.root, "SCHED RUN id=%s minute=%s op=%s" % (sid, minute, sched["op"]))
            res = run_op(dict(sched, id=sid), self.root,
                         {"TALKDISK_SCHEDULE_ID": str(sid), "TALKDISK_SCHEDULE_MINUTE": minute})
            res.update(schedule_id=sid, scheduled_minute=minute, host=socket.gethostname(),
                       agent_version=AGENT_VERSION)
            if approval:
                res["approval"] = approval
            run_dir = os.path.join(self.sched_dir, "runs", "%0*d" % (tc.ID_WIDTH, sid))
            os.makedirs(run_dir, exist_ok=True)
            tc.write_json_atomic(os.path.join(run_dir, minute.replace("-", "").replace(":", "") + ".json"), res)
            state.update(run_count=state.get("run_count", 0) + 1, last_status=res["status"],
                         last_run_at=res["finished_at"])
            log(self.root, "SCHED DONE id=%s minute=%s status=%s" % (sid, minute, res["status"]))
        state["next_run"] = cron.next_after(self._now(tz)).strftime("%Y-%m-%dT%H:%M") + (
            "Z" if tz == "utc" else " (prod local)")
        self._sched_write(sid, state)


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


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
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
    ap.add_argument("--no-schedules", action="store_true", help="ignore cron schedules from dev")
    ap.add_argument("--max-schedule-days", type=int, default=30)
    ap.add_argument("--once", action="store_true", help="one pass, then exit")
    a = ap.parse_args(argv)

    root = tc.resolve_root(a.root)
    tc.ensure_layout(root)
    allow = tuple(p.strip() for p in a.allow.split(",") if p.strip())
    agent = Agent(root, allow, a.approval,
                  tuple(p.strip() for p in a.approval_ops.split(",") if p.strip()),
                  Approvals(a.approval_dir, root), a.approval_timeout, a.max_schedule_days)
    log(root, "START host=%s allow=%s approval=%s schedules=%s ops=%d" % (
        socket.gethostname(), ",".join(allow), a.approval, "off" if a.no_schedules else "on",
        len([o for o in talkdisk_ops.OPS if agent.allowed(o)])))
    agent.recover()
    while True:
        try:
            with open(os.path.join(root, "agent.heartbeat"), "w", encoding="utf-8") as fh:
                fh.write("%s %s\n" % (tc.utcnow_iso(), socket.gethostname()))
            agent.process_inbox()
            agent.process_approvals()
            if not a.no_schedules:
                agent.process_schedules()
        except Exception as exc:  # noqa: BLE001 - keep the agent alive (e.g. share blip)
            log(root, "ERROR loop: %s: %s" % (type(exc).__name__, exc))
        if a.once:
            break
        time.sleep(a.interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
