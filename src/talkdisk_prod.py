"""PROD side: talk back to DEV through the shared folder.

Use from job code (prod_agent sets TALKDISK_ROOT, TALKDISK_JOB_ID and PYTHONPATH
for every job, so this import just works inside a job):

    from talkdisk_prod import ask_dev, kv_get, kv_set, kv_delete, kv_list

    rng = ask_dev("Which date range should I export?", timeout=600)
    last = kv_get("etl.last_run", default=None)
    kv_set("etl.last_run", {"at": "2026-12-03", "rows": 1234})

or from a PROD shell:

    python src/talkdisk_prod.py ask "Is it OK to restart the cluster?"
    python src/talkdisk_prod.py kv-get etl.last_run
    python src/talkdisk_prod.py kv-set etl.last_run '{"rows": 1234}'
    python src/talkdisk_prod.py kv-list etl.

`ask` requests are answered by the AI / person on DEV (MCP tool dev_reply).
`kv_*` requests are answered automatically by the DEV responder from a
DEV-local SQLite store. Values are JSON. Do not send secrets, customer PII or
customer financial data to DEV.
"""

import argparse
import getpass
import json
import os
import socket
import sys
import time

import talkdisk_common as tc

KV_KINDS = ("kv_get", "kv_set", "kv_delete", "kv_list")


class DevRequestError(RuntimeError):
    """DEV answered with an error, declined, or did not answer in time."""


def request(kind, payload, timeout=120, root=None, db=None, poll=1.0):
    """Send one request to DEV and block until it answers. Returns the response dict."""
    root = tc.resolve_root(root)
    tc.ensure_layout(root)
    base = tc.to_dev_dir(root)
    user, created = getpass.getuser(), tc.utcnow_iso()
    job_id = os.environ.get("TALKDISK_JOB_ID")
    note = payload.get("question") or payload.get("key") or payload.get("prefix") or ""
    req_id = tc.next_request_id(root, tc.resolve_db(db, tc.PROD_DB_ENV, "requests.db"),
                                kind, str(note)[:200], user, created)
    tc.write_main(base, req_id, {
        "id": req_id, "kind": kind, "payload": payload,
        "job_id": int(job_id) if job_id and job_id.isdigit() else None,
        "timeout": int(timeout), "created_at": created,
        "submitted_by": user, "host": socket.gethostname(),
    })
    folder = tc.id_dir(base, req_id)
    deadline = time.time() + timeout
    while time.time() < deadline:
        if tc.read_finished(folder) is not None:  # written last, after result.json
            res = tc.read_json(os.path.join(folder, tc.RESULT_FILE))
            if res.get("status") != "ok":
                raise DevRequestError("dev request %d %s: %s" % (
                    req_id, res.get("status"), res.get("error", "")))
            return res
        time.sleep(poll)
    raise DevRequestError("dev request %d (%s) got no answer within %ss; is the DEV "
                          "responder / MCP server running?" % (req_id, kind, timeout))


def ask_dev(question, timeout=600, context=None, **kw):
    """Ask the AI / person on DEV a question. Returns the answer text."""
    payload = {"question": question}
    if context is not None:
        payload["context"] = context
    return request("ask", payload, timeout=timeout, **kw)["answer"]


_MISSING = object()


def kv_get(key, default=_MISSING, timeout=60, **kw):
    res = request("kv_get", {"key": key}, timeout=timeout, **kw)
    if not res.get("found"):
        if default is _MISSING:
            raise KeyError(key)
        return default
    return res["value"]


def kv_set(key, value, timeout=60, **kw):
    return request("kv_set", {"key": key, "value": value}, timeout=timeout, **kw)


def kv_delete(key, timeout=60, **kw):
    return request("kv_delete", {"key": key}, timeout=timeout, **kw).get("deleted", False)


def kv_list(prefix="", timeout=60, **kw):
    return request("kv_list", {"prefix": prefix}, timeout=timeout, **kw)["items"]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--timeout", type=int, default=None)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("ask"); p.add_argument("question")
    p = sub.add_parser("kv-get"); p.add_argument("key")
    p = sub.add_parser("kv-set"); p.add_argument("key"); p.add_argument("value", help="JSON (bare text is stored as a string)")
    p = sub.add_parser("kv-delete"); p.add_argument("key")
    p = sub.add_parser("kv-list"); p.add_argument("prefix", nargs="?", default="")
    a = ap.parse_args()
    kw = {"root": a.root}
    if a.timeout:
        kw["timeout"] = a.timeout
    try:
        if a.cmd == "ask":
            print(ask_dev(a.question, **kw))
        elif a.cmd == "kv-get":
            print(json.dumps(kv_get(a.key, **kw), ensure_ascii=False))
        elif a.cmd == "kv-set":
            try:
                value = json.loads(a.value)
            except json.JSONDecodeError:
                value = a.value
            kv_set(a.key, value, **kw)
            print("ok")
        elif a.cmd == "kv-delete":
            print("deleted" if kv_delete(a.key, **kw) else "not found")
        elif a.cmd == "kv-list":
            print(json.dumps(kv_list(a.prefix, **kw), ensure_ascii=False, indent=2))
    except KeyError as exc:
        sys.stderr.write("not found: %s\n" % exc)
        return 1
    except DevRequestError as exc:
        sys.stderr.write("%s\n" % exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
