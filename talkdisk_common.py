"""Shared helpers for the dev <-> prod file-based bridge.

Folder layout under the shared root (both machines see the same folder):

    <root>/
      inbox/     <id>.json          job written by DEV, waiting to run
      running/   <id>.json          job claimed by PROD (atomic rename from inbox)
      done/      <id>.json          job PROD has finished (marked as run)
      outbox/    <id>.json          result written by PROD, read by DEV
      pending_approval/ <id>.json   job waiting for a person on PROD to approve
                                    (display copy; PROD runs its own local copy)
      agent.heartbeat               PROD agent writes this every poll
      agent.log                     PROD agent audit log
      to_dev/                       reverse channel, PROD -> DEV requests
        inbox/ running/ done/ outbox/   same lifecycle, roles swapped
        dev.heartbeat               DEV responder writes this every poll
        dev.log                     DEV responder audit log
      schedules/                    cron schedules (NOT cleaned by age)
        <id>.json                   written/removed by DEV (source of truth)
        state/<id>.json             written by PROD (active/expired/rejected, next run)
        runs/<id>/<YYYYMMDDTHHMM>.json   result of each run (cleaned after 1 day)

Each direction numbers its own messages from a SQLite DB on the *sender's*
local disk (never on the share: SQLite locking is unreliable over SMB/RDP):
  DEV  -> PROD jobs:     <project>/.talkdisk/jobs.db (TALKDISK_DB)
  PROD -> DEV requests:  <project>/.talkdisk/requests.db (TALKDISK_PROD_DB, on prod)

Every file is written to "<name>.tmp" first and then renamed, so a reader never
sees a half-written file. Stdlib only, Python 3.8+.
"""

import json
import os
import sqlite3
from datetime import datetime, timezone

SUBDIRS = ("inbox", "running", "done", "outbox")
ID_WIDTH = 8
ROOT_ENV = "TALKDISK_ROOT"
DATA_DIR_ENV = "TALKDISK_DATA_DIR"
DEFAULT_DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".talkdisk")
DB_ENV = "TALKDISK_DB"
PROD_DB_ENV = "TALKDISK_PROD_DB"
TO_DEV = "to_dev"
SCHEDULES = "schedules"


def utcnow_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse_iso(value):
    return datetime.fromisoformat(value)


def resolve_root(root=None):
    root = root or os.environ.get(ROOT_ENV)
    if not root:  # last resort: TALKDISK_ROOT in the .env file (the real environment always wins)
        import talkdisk_sql
        talkdisk_sql.load_env_file()
        root = os.environ.get(ROOT_ENV)
    if not root:
        raise SystemExit(
            "Shared folder not set. Pass --root, set %s, or put %s=... in .env "
            "(dev e.g. /mnt/c/talkdisk, prod e.g. \\\\tsclient\\Z\\talkdisk)." % (ROOT_ENV, ROOT_ENV)
        )
    return root


def to_dev_dir(root):
    return os.path.join(root, TO_DEV)


def schedules_dir(root):
    return os.path.join(root, SCHEDULES)


def schedule_control_dir(root):
    """DEV-owned pause switches: schedules/control/<id>.json (absent = enabled)."""
    return os.path.join(schedules_dir(root), "control")


def channel_dirs(root):
    """Both channel base folders: jobs to prod (root) and requests to dev."""
    return (root, to_dev_dir(root))


def ensure_layout(root):
    for base in channel_dirs(root):
        for sub in SUBDIRS:
            os.makedirs(os.path.join(base, sub), exist_ok=True)
    os.makedirs(os.path.join(root, "pending_approval"), exist_ok=True)
    for sub in ("state", "runs", "control"):
        os.makedirs(os.path.join(schedules_dir(root), sub), exist_ok=True)


def job_name(job_id):
    return "%0*d.json" % (ID_WIDTH, int(job_id))


def id_from_name(name):
    stem = name.split(".", 1)[0]
    return int(stem) if stem.isdigit() else None


def write_json_atomic(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def read_json(path):
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def data_dir():
    """Local state folder (SQLite DBs, audit logs): <project>/.talkdisk, which is gitignored.
    Override with TALKDISK_DATA_DIR. Never put it on the shared folder."""
    return os.path.abspath(os.path.expanduser(os.environ.get(DATA_DIR_ENV) or DEFAULT_DATA_DIR))


def resolve_db(db=None, env=DB_ENV, default="jobs.db"):
    return os.path.abspath(os.path.expanduser(db or os.environ.get(env) or os.path.join(data_dir(), default)))


def _max_id_in_folder(channel_dir, extra_dirs=()):
    last = 0
    for d in [os.path.join(channel_dir, sub) for sub in SUBDIRS] + list(extra_dirs):
        if os.path.isdir(d):
            for name in os.listdir(d):
                n = id_from_name(name)
                if n is not None and n > last:
                    last = n
    return last


# Audit / performance columns on the DEV jobs table. Added automatically to
# existing databases. `kind` holds the operation name (e.g. sql.select).
# Times: created_at = DEV clock; picked_up/approval/started/finished = PROD clock;
# result_seen_at = DEV clock. Durations are corrected by clock_skew_sec.
JOB_COLUMNS = (
    ("entry_type", "TEXT"),            # job | schedule
    ("args_json", "TEXT"),             # exact arguments (no secrets by design)
    ("args_sha256", "TEXT"),
    ("dev_host", "TEXT"),
    ("timeout_sec", "INTEGER"),
    ("ttl_sec", "INTEGER"),
    ("cron", "TEXT"),
    ("picked_up_at", "TEXT"),
    ("approval_requested_at", "TEXT"),
    ("approval_decided_at", "TEXT"),
    ("approval_decision", "TEXT"),     # approved | rejected | expired
    ("approved_by", "TEXT"),
    ("started_at", "TEXT"),
    ("finished_at", "TEXT"),
    ("result_seen_at", "TEXT"),
    ("status", "TEXT"),
    ("exit_code", "INTEGER"),
    ("error", "TEXT"),
    ("prod_host", "TEXT"),
    ("agent_version", "TEXT"),
    ("result_rows", "INTEGER"),        # rows / items / lines returned
    ("result_truncated", "INTEGER"),
    ("result_bytes", "INTEGER"),       # size of the result file
    ("clock_skew_sec", "REAL"),        # PROD clock minus DEV clock (estimate)
    ("queue_wait_sec", "REAL"),        # created -> picked up
    ("approval_wait_sec", "REAL"),     # approval requested -> decided
    ("run_sec", "REAL"),               # started -> finished
    ("total_sec", "REAL"),             # created -> finished
    ("end_to_end_sec", "REAL"),        # created -> result seen on DEV
)


def _migrate_jobs(con):
    have = {r[1] for r in con.execute("PRAGMA table_info(jobs)")}
    for name, typ in JOB_COLUMNS:
        if name not in have:
            try:
                con.execute("ALTER TABLE jobs ADD COLUMN %s %s" % (name, typ))
            except sqlite3.OperationalError as exc:  # another process added it first
                if "duplicate column" not in str(exc):
                    raise


def _connect(db_path, table):
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    con = sqlite3.connect(db_path, timeout=30, isolation_level=None)
    # No WAL: switching journal mode on a new DB can raise "locked" without
    # honouring busy_timeout under concurrent first use. Rollback journal +
    # BEGIN IMMEDIATE is plenty for ID allocation.
    con.execute("PRAGMA busy_timeout=30000")
    con.execute(
        "CREATE TABLE IF NOT EXISTS %s ("
        " id INTEGER PRIMARY KEY AUTOINCREMENT,"
        " kind TEXT, note TEXT, submitted_by TEXT, created_at TEXT)" % table
    )
    if table == "jobs":
        _migrate_jobs(con)
    return con


def next_id(root, channel_dir, db_path, table, kind=None, note=None,
            submitted_by=None, created_at=None, extra_dirs=(), extra=None):
    """Allocate a new, strictly increasing ID for one channel.

    Safe for many concurrent senders (BEGIN IMMEDIATE serialises writers).
    AUTOINCREMENT never reuses an ID. A new or lost DB is seeded from the
    highest ID still in the channel folder so the sequence never goes back.
    """
    if os.path.commonpath([db_path, os.path.abspath(root)]) == os.path.abspath(root):
        raise SystemExit("ID DB %s is inside the shared folder; put it on a local disk." % db_path)
    con = _connect(db_path, table)
    try:
        con.execute("BEGIN IMMEDIATE")
        seq = con.execute("SELECT seq FROM sqlite_sequence WHERE name=?", (table,)).fetchone()
        floor = _max_id_in_folder(channel_dir, extra_dirs)
        if seq is None or seq[0] < floor:
            con.execute("DELETE FROM sqlite_sequence WHERE name=?", (table,))
            con.execute("INSERT INTO sqlite_sequence(name, seq) VALUES (?, ?)", (table, floor))
        cols = {"kind": kind, "note": note, "submitted_by": submitted_by, "created_at": created_at}
        cols.update(extra or {})
        cur = con.execute(
            "INSERT INTO %s(%s) VALUES (%s)" % (table, ",".join(cols), ",".join("?" * len(cols))),
            tuple(cols.values()),
        )
        con.execute("COMMIT")
        return cur.lastrowid
    except BaseException:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()


def next_job_id(root, db_path, kind=None, note=None, submitted_by=None, created_at=None, extra=None):
    """DEV -> PROD job / schedule ID (DEV-local DB). Jobs and schedules share one sequence.

    `extra` sets audit columns (see JOB_COLUMNS) in the same insert.
    """
    return next_id(root, root, db_path, "jobs", kind, note, submitted_by, created_at,
                   extra_dirs=(schedules_dir(root),), extra=extra)


def next_request_id(root, db_path, kind=None, note=None, submitted_by=None, created_at=None):
    """PROD -> DEV request ID (PROD-local DB)."""
    return next_id(root, to_dev_dir(root), db_path, "requests", kind, note, submitted_by, created_at)
