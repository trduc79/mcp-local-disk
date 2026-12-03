"""DEV side: submit a job to PROD through the shared folder and read the result.

    export TALKDISK_ROOT=/mnt/c/talkdisk

    python dev_client.py run python -c "import sys; print(sys.version)"
    python dev_client.py run cmd -c "az account show"
    python dev_client.py run python -f query.py --timeout 900
    python dev_client.py submit cmd -c "databricks clusters list"   # no wait
    python dev_client.py result 42 --wait 60
    python dev_client.py status

Exit code of `run` / `result` mirrors the remote job (0 ok, 1 otherwise).
"""

import argparse
import getpass
import json
import os
import sys
import time
from datetime import datetime, timezone

import talkdisk_common as tc


def submit(root, kind, code, timeout=600, ttl=3600, cwd=None, note="", db=None):
    tc.ensure_layout(root)
    user, created = getpass.getuser(), tc.utcnow_iso()
    job_id = tc.next_job_id(root, tc.resolve_db(db), kind, note, user, created)
    job = {
        "id": job_id,
        "kind": kind,
        "code": code,
        "timeout": int(timeout),
        "ttl_sec": int(ttl),
        "cwd": cwd,
        "note": note,
        "submitted_by": user,
        "created_at": created,
    }
    tc.write_json_atomic(os.path.join(root, "inbox", tc.job_name(job_id)), job)
    return job_id


def get_result(root, job_id, wait=0.0, poll=1.0):
    path = os.path.join(root, "outbox", tc.job_name(job_id))
    deadline = time.time() + wait
    while True:
        if os.path.exists(path):
            return tc.read_json(path)
        if time.time() >= deadline:
            return None
        time.sleep(poll)


def job_state(root, job_id):
    name = tc.job_name(job_id)
    if os.path.exists(os.path.join(root, "outbox", name)):
        return "finished"
    for sub, state in (("running", "running"), ("inbox", "queued"), ("done", "done-no-result")):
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
        info.update(agent_host=host, heartbeat=ts, heartbeat_age_sec=round(age, 1),
                    agent_alive=age < 30)
    except FileNotFoundError:
        info.update(agent_alive=False, heartbeat=None)
    for sub in tc.SUBDIRS:
        d = os.path.join(root, sub)
        info[sub] = len([n for n in os.listdir(d) if n.endswith(".json")]) if os.path.isdir(d) else 0
    return info


def _read_code(args):
    if args.code is not None:
        return args.code
    if args.file:
        with open(args.file, "r", encoding="utf-8") as fh:
            return fh.read()
    if not sys.stdin.isatty():
        return sys.stdin.read()
    raise SystemExit("Provide code with -c, -f, or stdin.")


def _print_result(res):
    if res.get("stdout"):
        sys.stdout.write(res["stdout"])
        if not res["stdout"].endswith("\n"):
            sys.stdout.write("\n")
    if res.get("stderr"):
        sys.stderr.write(res["stderr"])
        if not res["stderr"].endswith("\n"):
            sys.stderr.write("\n")
    meta = {k: v for k, v in res.items() if k not in ("stdout", "stderr")}
    sys.stderr.write("[talkdisk] %s\n" % json.dumps(meta))
    return 0 if res.get("status") == "ok" else 1


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--db", help="local SQLite job-ID DB (or env %s, default ~/.talkdisk/jobs.db)" % tc.DB_ENV)
    sub = ap.add_subparsers(dest="cmd", required=True)

    for name in ("run", "submit"):
        p = sub.add_parser(name)
        p.add_argument("kind", choices=["python", "powershell", "cmd"])
        p.add_argument("-c", "--code")
        p.add_argument("-f", "--file")
        p.add_argument("--timeout", type=int, default=600, help="max run time on prod (s)")
        p.add_argument("--ttl", type=int, default=3600, help="discard if not started within (s)")
        p.add_argument("--cwd", help="working dir on prod")
        p.add_argument("--note", default="", help="free text recorded in the prod audit log")
        if name == "run":
            p.add_argument("--wait", type=float, default=None,
                           help="max seconds to wait for the result (default timeout+60)")

    p = sub.add_parser("result")
    p.add_argument("id", type=int)
    p.add_argument("--wait", type=float, default=0)

    sub.add_parser("status")
    args = ap.parse_args()
    root = tc.resolve_root(args.root)

    if args.cmd == "status":
        print(json.dumps(agent_status(root), indent=2))
        return 0

    if args.cmd == "result":
        res = get_result(root, args.id, wait=args.wait)
        if res is None:
            print(json.dumps({"id": args.id, "state": job_state(root, args.id)}))
            return 2
        return _print_result(res)

    code = _read_code(args)
    job_id = submit(root, args.kind, code, args.timeout, args.ttl, args.cwd, args.note, args.db)
    sys.stderr.write("[talkdisk] submitted id=%d\n" % job_id)
    if args.cmd == "submit":
        print(job_id)
        return 0

    wait = args.wait if args.wait is not None else args.timeout + 60
    res = get_result(root, job_id, wait=wait)
    if res is None:
        sys.stderr.write("[talkdisk] no result after %ss; state=%s. Check later: "
                         "dev_client.py result %d\n" % (wait, job_state(root, job_id), job_id))
        return 2
    return _print_result(res)


if __name__ == "__main__":
    sys.exit(main())
