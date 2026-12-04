"""DEV side: answer requests that PROD sends back through <root>/to_dev/.

- kv_get / kv_set / kv_delete / kv_list are answered automatically from a
  DEV-local SQLite store (default <project>/.talkdisk/kv.db, env TALKDISK_KV_DB).
- ask requests wait for the AI / a person: list them and reply.

The MCP server runs the automatic part in a background thread, so you only need
`serve` when the MCP server is not running:

    python src/dev_responder.py serve                 # loop, answers kv requests
    python src/dev_responder.py list                  # pending questions from prod
    python src/dev_responder.py reply 7 "use Nov 1-30"
    python src/dev_responder.py reply 7 "not allowed" --decline
    python src/dev_responder.py kv-list               # inspect the store locally
"""

import argparse
import contextlib
import json
import os
import socket
import sqlite3
import sys
import time
from datetime import datetime, timezone

import talkdisk_common as tc
import talkdisk_sql

KV_ENV = "TALKDISK_KV_DB"
KV_KINDS = ("kv_get", "kv_set", "kv_delete", "kv_list")
MAX_KEY_LEN = 256
MAX_VALUE_BYTES = 1_000_000


# ---------------------------------------------------------------- KV store

def kv_db_path(path=None):
    return tc.resolve_db(path, KV_ENV, "kv.db")


@contextlib.contextmanager
def _kv(path=None):
    p = kv_db_path(path)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    con = sqlite3.connect(p, timeout=30, isolation_level=None)
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL,"
                " updated_at TEXT, updated_by TEXT)")
    try:
        yield con
    finally:
        con.close()


def kv_get(key, path=None):
    with _kv(path) as con:
        row = con.execute("SELECT value, updated_at, updated_by FROM kv WHERE key=?", (key,)).fetchone()
    if row is None:
        return {"found": False}
    return {"found": True, "value": json.loads(row[0]), "updated_at": row[1], "updated_by": row[2]}


def kv_set(key, value, by, path=None):
    if not isinstance(key, str) or not key or len(key) > MAX_KEY_LEN:
        raise ValueError("key must be a non-empty string <= %d chars" % MAX_KEY_LEN)
    text = json.dumps(value, ensure_ascii=False)
    if len(text.encode("utf-8")) > MAX_VALUE_BYTES:
        raise ValueError("value larger than %d bytes" % MAX_VALUE_BYTES)
    with _kv(path) as con:
        con.execute("INSERT INTO kv(key, value, updated_at, updated_by) VALUES (?,?,?,?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
                    "updated_at=excluded.updated_at, updated_by=excluded.updated_by",
                    (key, text, tc.utcnow_iso(), by))
    return {"stored": True}


def kv_delete(key, path=None):
    with _kv(path) as con:
        cur = con.execute("DELETE FROM kv WHERE key=?", (key,))
    return {"deleted": cur.rowcount > 0}


def kv_list(prefix="", path=None):
    esc = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    with _kv(path) as con:
        rows = con.execute("SELECT key, value, updated_at, updated_by FROM kv "
                           "WHERE key LIKE ? ESCAPE '\\' ORDER BY key", (esc + "%",)).fetchall()
    return {"items": [{"key": k, "value": json.loads(v), "updated_at": u, "updated_by": b}
                      for k, v, u, b in rows]}


# ---------------------------------------------------------------- requests

def _log(root, msg):
    with open(os.path.join(tc.to_dev_dir(root), "dev.log"), "a", encoding="utf-8") as fh:
        fh.write("%s %s\n" % (tc.utcnow_iso(), msg))


def _pending(root):
    """IDs of requests from prod that nobody has claimed or answered yet, ascending."""
    base = tc.to_dev_dir(root)
    return [i for i in tc.list_ids(base)
            if os.path.exists(tc.id_file(base, i, tc.MAIN_FILE)) and tc.chan_state(base, i) == "queued"]


def _is_expired(req):
    try:
        age = (datetime.now(timezone.utc) - tc.parse_iso(req["created_at"])).total_seconds()
        return age > float(req.get("timeout", 3600)) + 30  # small grace for clock skew
    except (KeyError, ValueError):
        return False


def _finish(root, rid, req, response):
    base = tc.to_dev_dir(root)
    folder = tc.id_dir(base, rid)
    if response["status"] != "ok":
        tc.write_json_atomic(os.path.join(folder, tc.ERROR_FILE),
                             {"status": response["status"], "error": response.get("error")})
    tc.write_json_atomic(os.path.join(folder, tc.RESULT_FILE), response)
    try:
        import talkdisk_metrics
        talkdisk_metrics.record_prod_request(req, response)
    except Exception:  # noqa: BLE001 - metrics must never block answering prod
        pass
    tc.log_line(folder, "ANSWERED status=%s by=%s" % (response["status"], response.get("answered_by")))
    tc.write_finished(folder, 0 if response["status"] == "ok" else 1)  # last: prod waits for this marker


def _handle_kv(req, kv_path=None):
    p = req.get("payload") or {}
    by = "prod:%s/%s job=%s" % (req.get("host"), req.get("submitted_by"), req.get("job_id"))
    kind = req["kind"]
    if kind == "kv_get":
        return kv_get(p["key"], kv_path)
    if kind == "kv_set":
        return kv_set(p["key"], p.get("value"), by, kv_path)
    if kind == "kv_delete":
        return kv_delete(p["key"], kv_path)
    return kv_list(p.get("prefix", ""), kv_path)


def serve_once(root, kv_path=None):
    """Answer pending kv requests and expire stale questions. Never answers asks."""
    tc.ensure_layout(root)
    base = tc.to_dev_dir(root)
    with open(os.path.join(base, "dev.heartbeat"), "w", encoding="utf-8") as fh:
        fh.write("%s %s\n" % (tc.utcnow_iso(), socket.gethostname()))
    for rid in _pending(root):
        try:
            req = tc.read_json(tc.id_file(base, rid, tc.MAIN_FILE))
        except (FileNotFoundError, ValueError):
            continue
        if req.get("kind") == "ask":
            if _is_expired(req):
                _finish(root, rid, req, {"id": rid, "status": "expired",
                        "error": "prod stopped waiting", "answered_at": tc.utcnow_iso()})
                _log(root, "EXPIRE id=%s ask" % rid)
            continue
        tc.write_state(base, rid, "running")  # claim
        resp = {"id": rid, "answered_at": None, "answered_by": "dev-responder"}
        if req.get("kind") not in KV_KINDS:
            resp.update(status="rejected", error="unknown kind %r" % req.get("kind"))
        else:
            try:
                resp.update(status="ok", **_handle_kv(req, kv_path))
            except Exception as exc:  # noqa: BLE001
                resp.update(status="error", error="%s: %s" % (type(exc).__name__, exc))
        resp["answered_at"] = tc.utcnow_iso()
        _finish(root, rid, req, resp)
        _log(root, "KV id=%s kind=%s key=%r job=%s status=%s" % (
            rid, req.get("kind"), (req.get("payload") or {}).get("key"), req.get("job_id"), resp["status"]))


def serve_forever(root, interval=1.0, kv_path=None, stop=None):
    while stop is None or not stop.is_set():
        try:
            serve_once(root, kv_path)
        except Exception as exc:  # noqa: BLE001 - keep serving through share blips
            try:
                _log(root, "ERROR serve: %s: %s" % (type(exc).__name__, exc))
            except OSError:
                pass
        time.sleep(interval)


def list_asks(root, job_id=None):
    out = []
    for rid in _pending(root):
        try:
            req = tc.read_json(tc.id_file(tc.to_dev_dir(root), rid, tc.MAIN_FILE))
        except (FileNotFoundError, ValueError):
            continue
        if req.get("kind") != "ask" or _is_expired(req):
            continue
        if job_id is not None and req.get("job_id") != job_id:
            continue
        p = req.get("payload") or {}
        out.append({"id": req["id"], "job_id": req.get("job_id"), "question": p.get("question"),
                    "context": p.get("context"), "created_at": req.get("created_at"),
                    "timeout": req.get("timeout"), "from": "%s/%s" % (req.get("host"), req.get("submitted_by"))})
    return out


def reply(root, req_id, answer, decline=False, by="dev"):
    base = tc.to_dev_dir(root)
    try:
        if tc.chan_state(base, req_id) != "queued":
            raise FileNotFoundError
        req = tc.read_json(tc.id_file(base, req_id, tc.MAIN_FILE))
    except FileNotFoundError:
        raise ValueError("request %s is not pending (already answered, expired or unknown)" % req_id)
    if req.get("kind") != "ask":
        raise ValueError("request %s is %s, not ask; it is answered automatically" % (req_id, req.get("kind")))
    resp = {"id": req_id, "answered_by": by, "answered_at": tc.utcnow_iso()}
    if decline:
        resp.update(status="declined", error=answer)
    else:
        resp.update(status="ok", answer=answer)
    _finish(root, req_id, req, resp)
    _log(root, "%s id=%s job=%s" % ("DECLINE" if decline else "REPLY", req_id, req.get("job_id")))
    return resp


def main():
    talkdisk_sql._ensure_env()  # always load .env (real environment variables win)
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--kv-db", help="local KV SQLite (or env %s, default <project>/.talkdisk/kv.db)" % KV_ENV)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("serve"); p.add_argument("--interval", type=float, default=1.0)
    p = sub.add_parser("list"); p.add_argument("--job", type=int)
    p = sub.add_parser("reply"); p.add_argument("id", type=int); p.add_argument("answer")
    p.add_argument("--decline", action="store_true")
    p = sub.add_parser("kv-list"); p.add_argument("prefix", nargs="?", default="")
    a = ap.parse_args()
    root = tc.resolve_root(a.root)

    if a.cmd == "serve":
        print("serving %s (kv: %s)" % (tc.to_dev_dir(root), kv_db_path(a.kv_db)))
        serve_forever(root, a.interval, a.kv_db)
    elif a.cmd == "list":
        print(json.dumps(list_asks(root, a.job), ensure_ascii=False, indent=2))
    elif a.cmd == "reply":
        print(json.dumps(reply(root, a.id, a.answer, a.decline), ensure_ascii=False))
    elif a.cmd == "kv-list":
        print(json.dumps(kv_list(a.prefix, a.kv_db)["items"], ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
