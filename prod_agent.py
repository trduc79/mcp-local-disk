"""PROD side: poll the shared folder, run jobs, write results.

Run on the production machine (where az / databricks / SQL Server work):

    python prod_agent.py --root \\\\tsclient\\Z\\talkdisk

Job kinds:
    python      run the code with this Python interpreter
    powershell  run the code with powershell -NoProfile
    cmd         run the code through the OS shell (cmd.exe on Windows)

Jobs can talk back to DEV with `from talkdisk_prod import ask_dev, kv_get, kv_set`
(the agent puts its own folder on PYTHONPATH and sets TALKDISK_ROOT / TALKDISK_JOB_ID).

Secrets (SQL password etc.) must live in PROD environment variables and be read
by the job code via os.environ. They must never be written into a job file.
"""

import argparse
import os
import platform
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

import talkdisk_common as tc

DEFAULT_KINDS = ("python", "powershell", "cmd")
MAX_OUTPUT_CHARS = 1_000_000


def log(root, msg):
    line = "%s %s\n" % (tc.utcnow_iso(), msg)
    sys.stdout.write(line)
    sys.stdout.flush()
    with open(os.path.join(root, "agent.log"), "a", encoding="utf-8") as fh:
        fh.write(line)


def truncate(text):
    if text is None:
        return ""
    if len(text) <= MAX_OUTPUT_CHARS:
        return text
    return text[:MAX_OUTPUT_CHARS] + "\n...[truncated %d chars]" % (len(text) - MAX_OUTPUT_CHARS)


def build_command(kind, code, workdir):
    if kind == "python":
        path = os.path.join(workdir, "job.py")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(code)
        return [sys.executable, path], False
    if kind == "powershell":
        path = os.path.join(workdir, "job.ps1")
        with open(path, "w", encoding="utf-8-sig") as fh:
            fh.write(code)
        exe = "powershell" if platform.system() == "Windows" else "pwsh"
        return [exe, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", path], False
    if kind == "cmd":
        return code, True
    raise ValueError("unknown kind %r" % kind)


AGENT_DIR = os.path.dirname(os.path.abspath(__file__))


def job_env(root, job_id):
    """Inherit the agent's env (secrets stay on prod) + let the job talk back to dev."""
    env = dict(os.environ)
    env["TALKDISK_ROOT"] = root
    env["TALKDISK_JOB_ID"] = str(job_id)
    env["PYTHONPATH"] = os.pathsep.join(p for p in (AGENT_DIR, env.get("PYTHONPATH")) if p)
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def run_job(job, workdir_base, root):
    kind = job.get("kind")
    code = job.get("code", "")
    timeout = int(job.get("timeout", 600))
    started = tc.utcnow_iso()
    t0 = time.time()
    result = {"status": "error", "exit_code": None, "stdout": "", "stderr": ""}
    # Job scripts go to a PROD-local temp dir, not the shared folder.
    with tempfile.TemporaryDirectory(dir=workdir_base) as workdir:
        try:
            cmd, shell = build_command(kind, code, workdir)
            proc = subprocess.run(
                cmd, shell=shell, cwd=job.get("cwd") or workdir,
                capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=timeout, stdin=subprocess.DEVNULL, env=job_env(root, job.get("id")),
            )
            result.update(
                status="ok" if proc.returncode == 0 else "failed",
                exit_code=proc.returncode,
                stdout=truncate(proc.stdout), stderr=truncate(proc.stderr),
            )
        except subprocess.TimeoutExpired as exc:
            out = exc.stdout.decode("utf-8", "replace") if isinstance(exc.stdout, bytes) else exc.stdout
            err = exc.stderr.decode("utf-8", "replace") if isinstance(exc.stderr, bytes) else exc.stderr
            result.update(status="timeout", stdout=truncate(out),
                          stderr=truncate(err) + "\n[killed after %ds]" % timeout)
        except Exception as exc:  # noqa: BLE001 - report anything back to dev
            result.update(status="error", stderr="%s: %s" % (type(exc).__name__, exc))
    result.update(started_at=started, finished_at=tc.utcnow_iso(),
                  duration_sec=round(time.time() - t0, 3))
    return result


def is_expired(job):
    created = job.get("created_at")
    ttl = job.get("ttl_sec")
    if not created or not ttl:
        return False
    age = (datetime.now(timezone.utc) - tc.parse_iso(created)).total_seconds()
    return age > float(ttl)


def process_one(root, name, allowed_kinds, workdir_base):
    inbox_path = os.path.join(root, "inbox", name)
    running_path = os.path.join(root, "running", name)
    try:
        os.replace(inbox_path, running_path)  # claim the job
    except FileNotFoundError:
        return  # someone else took it / cleaned up

    job_id = tc.id_from_name(name)
    base = {"id": job_id, "host": socket.gethostname()}
    try:
        job = tc.read_json(running_path)
    except Exception as exc:  # noqa: BLE001
        job = {}
        result = dict(base, status="error", stderr="bad job file: %s" % exc)
    else:
        if job.get("id") != job_id:
            result = dict(base, status="error", stderr="id in file does not match filename")
        elif job.get("kind") not in allowed_kinds:
            result = dict(base, status="rejected",
                          stderr="kind %r not allowed on this agent (allowed: %s)"
                          % (job.get("kind"), ", ".join(allowed_kinds)))
        elif is_expired(job):
            result = dict(base, status="expired", stderr="job older than its ttl; not run")
        else:
            log(root, "RUN  id=%s kind=%s by=%s note=%r" % (
                job_id, job.get("kind"), job.get("submitted_by"), job.get("note", "")))
            result = dict(base, **run_job(job, workdir_base, root))

    tc.write_json_atomic(os.path.join(root, "outbox", name), result)
    job["processed_at"] = tc.utcnow_iso()
    job["result_status"] = result["status"]
    tc.write_json_atomic(running_path, job)
    os.replace(running_path, os.path.join(root, "done", name))  # mark as run
    log(root, "DONE id=%s status=%s exit=%s" % (job_id, result["status"], result.get("exit_code")))


def recover_running(root):
    """Jobs left in running/ by a crashed agent are reported, not re-run."""
    for name in sorted(os.listdir(os.path.join(root, "running"))):
        if not name.endswith(".json") or tc.id_from_name(name) is None:
            continue
        job_id = tc.id_from_name(name)
        out = os.path.join(root, "outbox", name)
        if not os.path.exists(out):
            tc.write_json_atomic(out, {"id": job_id, "host": socket.gethostname(),
                                       "status": "error",
                                       "stderr": "agent restarted while job was running; not re-run"})
        os.replace(os.path.join(root, "running", name), os.path.join(root, "done", name))
        log(root, "RECOVER id=%s marked done (interrupted)" % job_id)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--interval", type=float, default=2.0, help="poll interval seconds")
    ap.add_argument("--allow", default=",".join(DEFAULT_KINDS),
                    help="comma-separated job kinds this agent will run")
    ap.add_argument("--once", action="store_true", help="process pending jobs then exit")
    args = ap.parse_args()

    root = tc.resolve_root(args.root)
    tc.ensure_layout(root)
    allowed = tuple(k.strip() for k in args.allow.split(",") if k.strip())
    workdir_base = tempfile.gettempdir()
    log(root, "START host=%s allow=%s interval=%ss" % (socket.gethostname(), allowed, args.interval))
    recover_running(root)

    while True:
        try:
            with open(os.path.join(root, "agent.heartbeat"), "w", encoding="utf-8") as fh:
                fh.write("%s %s\n" % (tc.utcnow_iso(), socket.gethostname()))
            pending = sorted(
                n for n in os.listdir(os.path.join(root, "inbox"))
                if n.endswith(".json") and tc.id_from_name(n) is not None
            )
            for name in pending:  # sequential, lowest ID first
                process_one(root, name, allowed, workdir_base)
        except Exception as exc:  # noqa: BLE001 - keep the agent alive (e.g. share blip)
            log(root, "ERROR loop: %s: %s" % (type(exc).__name__, exc))
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
