"""Shared helpers for the dev <-> prod file-based bridge.

Every message has an ID, and every ID is a FOLDER, so a job can grow new files
(logs, artifacts, ...) without changing the protocol. Layout 2 under the shared root,
which both machines see:

    <root>/
      layout.json                   {"layout": 2}
      jobs/<id>/                    DEV -> PROD job
        main.json                   IN   written by DEV (atomic): {op, args, ...}. No main.json = ignored
        state.json                  PROD running | awaiting_approval   (claim / approval marker)
        stop.json                   IN   written by DEV to stop the task: the queue never starts it, and a running
                                         one is killed. The task still finishes normally, with status "cancelled"
        queue.json                  PROD which queue it waits in after a promote/demote (else main.json "queue")
        log.log                     OUT  appended by PROD while the job runs (live feedback)
        result.json                 OUT  final result (status ok/failed/...)
        error.json                  OUT  only when it did not succeed: what went wrong (+ traceback)
        finished                    OUT  written LAST; its mere presence means "done". Content = exit
                                         code: 0 succeeded, anything else failed
      heartbeat/<id>.hb             PROD agent writes a NEW file every second ("<utc> <host> layout=2 ..."), id
                                    increasing; never rewrites one (a rewrite can fail when DEV has it open).
                                    DEV reads the highest id and deletes files older than 5 minutes
      agent.heartbeat               legacy single file of agents older than this layout; read only as a fallback
      ping.json / pong.json         DEV asks, PROD answers (one writer each): ping, task status, promote/demote
                                    {nonce, action, id?} -> {nonce, ok, pong?, ...}. Answered by a background
                                    thread, so it works while a long job runs.
      agents/<instance>.json        PROD one file per RUNNING agent process (pid, host, version, started_at,
                                    heartbeat, current job), rewritten every second by that agent only. More than
                                    one fresh file = duplicate agents. Removed when the agent exits cleanly
      agents/<instance>.stop.json   IN   written by DEV (or prod_agent.py stop-agent) to ask THAT agent to exit:
                                    {mode: "graceful" | "now", by, at}
      agent.log                     PROD agent audit log
      agent.last_error.json         last error the agent loop hit (shown by prod_status)
      to_dev/<id>/                  reverse channel, PROD -> DEV request; same files, roles swapped
        dev.heartbeat, dev.log      DEV responder
      schedules/<id>/               cron schedule (definitions are NOT cleaned by age)
        main.json                   IN   what to run: {op, args, note, ...}; editing it needs re-approval
        schedule.json               IN   when to run: {cron, tz, until, ...}; written last = the commit
        control.json                IN   DEV pause switch (absent = enabled)
        state.json                  PROD active/disabled/expired/rejected, next run, last_error
        runs/<YYYYMMDDTHHMM>/       one folder per run, same OUT files as a job (log.log, result.json,
                                    error.json, finished); cleaned after 1 day

Each direction numbers its own messages from a SQLite DB on the *sender's*
local disk (never on the share: SQLite locking is unreliable over SMB/RDP):
  DEV  -> PROD jobs:     <project>/.talkdisk/jobs.db (TALKDISK_DB)
  PROD -> DEV requests:  <project>/.talkdisk/requests.db (TALKDISK_PROD_DB, on prod)

Every file is written to "<name>.tmp" first and then renamed, so a reader never
sees a half-written file. Stdlib only, Python 3.8+.
"""

import contextlib
import json
import os
import shutil
import sqlite3
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone

LAYOUT_VERSION = 2
JOBS = "jobs"
MAIN_FILE, SCHEDULE_FILE, CONTROL_FILE = "main.json", "schedule.json", "control.json"
PING_FILE, PONG_FILE, QUEUE_FILE, STOP_FILE = "ping.json", "pong.json", "queue.json", "stop.json"
PREPARING_FILE = "preparing.json"  # jobs/<id>/preparing.json: DEV reserved the ID and is still building the payload (no main.json yet, so PROD ignores it)
DELETED_FILE = "deleted.json"   # schedules/<id>/deleted.json: copy of the definition kept when a schedule is deleted, so it can be restored
REARM_FILE = "rearm.json"       # schedules/<id>/rearm.json: "enable a completed schedule again" (dashboard switch); the agent consumes it
RETRY_FILE = "retry.json"       # schedules/<id>/retry.json: "run this schedule once now" (dashboard Retry); stop.json there = force stop
STATE_FILE, RESULT_FILE, ERROR_FILE, LOG_FILE, FINISHED_FILE = (
    "state.json", "result.json", "error.json", "log.log", "finished")
ID_WIDTH = 8
ROOT_ENV = "TALKDISK_ROOT"
DATA_DIR_ENV = "TALKDISK_DATA_DIR"
CODE_DIR = os.path.dirname(os.path.abspath(__file__))      # <project>/src: the code (what an update replaces)
PROJECT_DIR = os.path.dirname(CODE_DIR)                     # <project>: .env, .talkdisk, pyproject.toml, uv.lock
DEFAULT_DATA_DIR = os.path.join(PROJECT_DIR, ".talkdisk")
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


def jobs_dir(root):
    return os.path.join(root, JOBS)


def to_dev_dir(root):
    return os.path.join(root, TO_DEV)


def schedules_dir(root):
    return os.path.join(root, SCHEDULES)


def channel_dirs(root):
    """Both channel base folders: jobs to prod and requests to dev."""
    return (jobs_dir(root), to_dev_dir(root))


AGENTS = "agents"
AGENT_FRESH_ENV = "TALKDISK_AGENT_FRESH_SEC"


def agent_fresh_sec():
    """A heartbeat / registry entry older than this (default 60 s) belongs to an agent that is gone or stuck.
    Read on each call so a .env loaded after import still applies."""
    try:
        v = float(os.environ.get(AGENT_FRESH_ENV) or 60)
        return v if v > 0 else 60.0
    except ValueError:
        return 60.0
AGENT_FORGET_SEC = 86400  # ... and one older than this is deleted by whoever lists the agents


def agents_dir(root):
    return os.path.join(root, AGENTS)


def agent_file(root, instance):
    return os.path.join(agents_dir(root), "%s.json" % instance)


def agent_stop_file(root, instance):
    return os.path.join(agents_dir(root), "%s.stop.json" % instance)


def list_agents(root, forget_old=True):
    """Every agent registry entry, newest heartbeat first. Each gets alive (fresh heartbeat), age_sec and
    stopping (a stop request is waiting). Entries of agents that died without cleaning up are removed after
    a day."""
    out = []
    try:
        names = os.listdir(agents_dir(root))
    except OSError:
        return out
    now = datetime.now(timezone.utc)
    for n in names:
        if not n.endswith(".json") or n.endswith(".stop.json"):
            continue
        path = os.path.join(agents_dir(root), n)
        try:
            info = read_json(path)
            age = (now - parse_iso(info["heartbeat"])).total_seconds()
        except (OSError, ValueError, KeyError, TypeError):
            continue  # being rewritten right now, or not ours
        if forget_old and age > AGENT_FORGET_SEC:
            for f in (path, agent_stop_file(root, n[:-5])):
                try:
                    os.remove(f)
                except OSError:
                    pass
            continue
        info.update(age_sec=round(age, 1), alive=age < agent_fresh_sec(),
                    stopping=os.path.exists(agent_stop_file(root, info.get("instance") or n[:-5])),
                    forced=info.get("status") == "force_stopped" and age >= agent_fresh_sec())
        out.append(info)
    return sorted(out, key=lambda a: a["heartbeat"], reverse=True)


def request_agent_stop(root, instance, mode="graceful", by=""):
    """Ask one agent instance to exit. graceful: finish the running job first, take no new one.
    now: kill the running job (status cancelled) and exit."""
    if mode not in ("graceful", "now"):
        raise ValueError("mode must be graceful or now")
    if not os.path.exists(agent_file(root, instance)):
        raise ValueError("unknown agent instance %r (see the agents list)" % instance)
    write_json_atomic(agent_stop_file(root, instance), {"mode": mode, "by": by, "at": utcnow_iso()})
    if mode == "now":
        # A stale agent (dead or hung, heartbeat old) will never read the stop file: record the outcome here so
        # the dashboard shows "force stopped". A live agent rewrites its own entry on the next heartbeat.
        try:
            info = read_json(agent_file(root, instance))
            age = (datetime.now(timezone.utc) - parse_iso(info["heartbeat"])).total_seconds()
            if age >= agent_fresh_sec():
                info.update(status="force_stopped", stop_mode="now", forced_by=by, forced_at=utcnow_iso())
                write_json_atomic(agent_file(root, instance), info)
                try:
                    os.remove(agent_stop_file(root, instance))
                except OSError:
                    pass
        except (OSError, ValueError, KeyError, TypeError):
            pass


def ensure_layout(root):
    for d in (jobs_dir(root), to_dev_dir(root), schedules_dir(root), agents_dir(root), heartbeat_dir(root)):
        os.makedirs(d, exist_ok=True)
    marker = os.path.join(root, "layout.json")
    if not os.path.exists(marker):
        try:
            write_json_atomic(marker, {"layout": LAYOUT_VERSION})
        except OSError:
            pass  # informational only; another process may be writing it right now


def id_name(job_id):
    """Folder name of an ID: zero padded, no extension."""
    return "%0*d" % (ID_WIDTH, int(job_id))


def id_from_name(name):
    stem = name.split(".", 1)[0]
    return int(stem) if stem.isdigit() else None


def id_dir(base, job_id):
    return os.path.join(base, id_name(job_id))


def id_file(base, job_id, filename):
    return os.path.join(base, id_name(job_id), filename)


def list_ids(base):
    """IDs that have a folder under `base`, ascending."""
    if not os.path.isdir(base):
        return []
    ids = []
    for n in os.listdir(base):
        i = id_from_name(n)
        if i is not None and "." not in n and os.path.isdir(os.path.join(base, n)):
            ids.append(i)
    return sorted(ids)


def read_state(base, job_id):
    try:
        return read_json(id_file(base, job_id, STATE_FILE))
    except (FileNotFoundError, ValueError):
        return None


def write_state(base, job_id, state, **extra):
    """Record the stage of an ID (running / awaiting_approval) next to its main.json."""
    data = dict(extra, state=state, at=utcnow_iso())
    write_json_atomic(id_file(base, job_id, STATE_FILE), data)
    return data


def read_finished(folder):
    """Exit code stored in <folder>/finished (0 = succeeded), or None while the ID is not finished."""
    try:
        with open(os.path.join(folder, FINISHED_FILE), "r", encoding="utf-8") as fh:
            text = fh.read().strip()
    except FileNotFoundError:
        return None
    try:
        return int(text)
    except ValueError:
        return 1  # present but unreadable: it is finished, and we cannot call it a success


def write_finished(folder, code):
    """Write the `finished` marker. Call it LAST, after result.json / error.json / log.log are complete."""
    tmp = os.path.join(folder, FINISHED_FILE + ".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("%d\n" % int(code))
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, os.path.join(folder, FINISHED_FILE))


def log_line(folder, msg):
    """Append one timestamped line to <folder>/log.log (live feedback for DEV). Never raises."""
    try:
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, LOG_FILE), "a", encoding="utf-8") as fh:
            fh.write("%s %s\n" % (utcnow_iso(), str(msg).replace("\n", " | ")))
    except OSError:
        pass


def tail_log(folder, lines=20):
    try:
        with open(os.path.join(folder, LOG_FILE), "r", encoding="utf-8", errors="replace") as fh:
            return [ln.rstrip("\n") for ln in fh.readlines()[-int(lines):]]
    except FileNotFoundError:
        return []


def chan_state(base, job_id):
    """finished | running | awaiting_approval | queued | preparing | unknown, from the files in the ID's folder."""
    folder = id_dir(base, job_id)
    if os.path.exists(os.path.join(folder, FINISHED_FILE)):
        return "finished"
    st = read_state(base, job_id)
    if st and st.get("state"):
        return st["state"]
    if os.path.exists(os.path.join(folder, MAIN_FILE)):
        return "queued"
    if os.path.exists(os.path.join(folder, PREPARING_FILE)):
        return "preparing"
    return "unknown"


def count_states(base):
    out = {"queued": 0, "running": 0, "awaiting_approval": 0, "finished": 0}
    for i in list_ids(base):
        st = chan_state(base, i)
        if st in out:
            out[st] += 1
    return out


def write_main(base, job_id, data):
    """DEV side: queue a request. main.json appears atomically, so PROD never sees half of it."""
    os.makedirs(id_dir(base, job_id), exist_ok=True)
    write_json_atomic(id_file(base, job_id, MAIN_FILE), data)


@contextlib.contextmanager
def tempdir(prefix="talkdisk-"):
    """Temporary folder whose cleanup never raises. On Windows a folder can stay locked for a moment
    (antivirus, a child process still holding it as cwd); that must not turn a finished job into an error."""
    path = tempfile.mkdtemp(prefix=prefix)
    try:
        yield path
    finally:
        for attempt in range(6):
            try:
                shutil.rmtree(path)
                break
            except FileNotFoundError:
                break
            except OSError:
                time.sleep(0.25 * (attempt + 1))
        else:
            shutil.rmtree(path, ignore_errors=True)


def write_json_atomic(path, data):
    tmp = "%s.%s.tmp" % (path, uuid.uuid4().hex[:8])  # unique: two writers of one file must not share a temp
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)
        fh.flush()
        os.fsync(fh.fileno())
    # On Windows os.replace fails with PermissionError (WinError 5) while a reader, antivirus or indexer holds the
    # destination open for a moment: retry with a short backoff, and never leave the temp file behind.
    attempts = 8
    for attempt in range(attempts):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if attempt == attempts - 1:
                try:
                    os.remove(tmp)
                except OSError:
                    pass
                raise
            time.sleep(0.05 * (attempt + 1))
        except BaseException:
            try:
                os.remove(tmp)
            except OSError:
                pass
            raise


HEARTBEAT_DIR = "heartbeat"
HEARTBEAT_KEEP_SEC = 300   # DEV deletes heartbeat files older than this


def heartbeat_dir(root):
    return os.path.join(root, HEARTBEAT_DIR)


def heartbeat_ids(root):
    """Ids of the heartbeat files present, ascending."""
    try:
        names = os.listdir(heartbeat_dir(root))
    except OSError:
        return []
    return sorted(i for i in (id_from_name(n) for n in names if n.endswith(".hb")) if i is not None)


def write_heartbeat(root, hb_id, text):
    """Write heartbeat/<id>.hb under a temp name, then rename: a brand new name, so nothing to lock against."""
    d = heartbeat_dir(root)
    os.makedirs(d, exist_ok=True)
    tmp = os.path.join(d, "%s.%s.tmp" % (id_name(hb_id), uuid.uuid4().hex[:8]))
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(text)
    os.rename(tmp, os.path.join(d, id_name(hb_id) + ".hb"))


def read_latest_heartbeat(root):
    """(text, mtime) of the highest-id readable heartbeat file; falls back to the legacy agent.heartbeat.
    Raises FileNotFoundError when there is none."""
    for i in reversed(heartbeat_ids(root)[-5:]):
        p = os.path.join(heartbeat_dir(root), id_name(i) + ".hb")
        try:
            with open(p, "r", encoding="utf-8") as fh:
                text = fh.read()
            if text.strip():
                return text, os.path.getmtime(p)
        except OSError:
            continue
    p = os.path.join(root, "agent.heartbeat")
    with open(p, "r", encoding="utf-8") as fh:
        text = fh.read()
    return text, os.path.getmtime(p)


def clean_heartbeats(root, keep_sec=HEARTBEAT_KEEP_SEC):
    """DEV side: delete heartbeat files (and stray temp files) older than keep_sec. The newest file is always kept."""
    d = heartbeat_dir(root)
    try:
        names = sorted(os.listdir(d))
    except OSError:
        return 0
    now, removed = time.time(), 0
    for n in names[:-1]:
        p = os.path.join(d, n)
        try:
            if now - os.path.getmtime(p) > keep_sec:
                os.remove(p)
                removed += 1
        except OSError:
            pass
    return removed


def write_text_atomic(path, text):
    tmp = "%s.%s.tmp" % (path, uuid.uuid4().hex[:8])
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(text)
        fh.flush()
    os.replace(tmp, path)


def remove_schedule(root, sid):
    """Delete a schedule: keep a copy of its definition (deleted.json) so it can be restored, then remove the
    definition (schedule.json first: the agent sees it vanish). True if it existed."""
    sdir = schedules_dir(root)
    main, when = (read_json(id_file(sdir, sid, n)) if os.path.exists(id_file(sdir, sid, n)) else None
                  for n in (MAIN_FILE, SCHEDULE_FILE))
    if main is not None and when is not None:
        write_json_atomic(id_file(sdir, sid, DELETED_FILE), {"main": main, "schedule": when, "deleted_at": utcnow_iso()})
    removed = False
    for name in (SCHEDULE_FILE, MAIN_FILE, CONTROL_FILE):
        try:
            os.remove(id_file(sdir, sid, name))
            removed = removed or name != CONTROL_FILE
        except FileNotFoundError:
            pass
    return removed


def restore_schedule(root, sid, extend_days=7):
    """Bring a deleted schedule back from deleted.json (same id, same op, arguments and cron). If its end date has
    passed it runs for `extend_days` more days. The agent starts it afresh (run count 0). Raises ValueError when
    there is nothing to restore (never deleted, already restored, or deleted before backups existed)."""
    sdir = schedules_dir(root)
    if os.path.exists(id_file(sdir, sid, SCHEDULE_FILE)):
        raise ValueError("schedule %s is not deleted" % sid)
    path = id_file(sdir, sid, DELETED_FILE)
    bak = read_json(path) if os.path.exists(path) else None
    if not bak or not bak.get("main") or not bak.get("schedule"):
        raise ValueError("schedule %s has no saved definition to restore (deleted before backups existed)" % sid)
    main, when = bak["main"], dict(bak["schedule"])
    until = parse_iso(when["until"]) if when.get("until") else None
    now = datetime.now(timezone.utc)
    if until is None or until <= now:
        when["until"] = (now + timedelta(days=extend_days)).isoformat(timespec="seconds")
    write_json_atomic(id_file(sdir, sid, MAIN_FILE), main)
    write_json_atomic(id_file(sdir, sid, SCHEDULE_FILE), when)       # last = the commit
    os.remove(path)
    return when["until"]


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
    for d in [channel_dir] + list(extra_dirs):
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


def is_inside(path, root):
    """True if path is root or lies under it. Different drives/UNC shares (ValueError) -> False."""
    path, root = os.path.abspath(path), os.path.abspath(root)
    try:
        return os.path.normcase(os.path.commonpath([path, root])) == os.path.normcase(root)
    except ValueError:  # e.g. C:\\... vs \\\\tsclient\\Z\\...: cannot be inside
        return False


def next_id(root, channel_dir, db_path, table, kind=None, note=None,
            submitted_by=None, created_at=None, extra_dirs=(), extra=None):
    """Allocate a new, strictly increasing ID for one channel.

    Safe for many concurrent senders (BEGIN IMMEDIATE serialises writers).
    AUTOINCREMENT never reuses an ID. A new or lost DB is seeded from the
    highest ID still in the channel folder so the sequence never goes back.
    """
    if is_inside(db_path, root):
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
    return next_id(root, jobs_dir(root), db_path, "jobs", kind, note, submitted_by, created_at,
                   extra_dirs=(schedules_dir(root),), extra=extra)


def next_request_id(root, db_path, kind=None, note=None, submitted_by=None, created_at=None):
    """PROD -> DEV request ID (PROD-local DB)."""
    return next_id(root, to_dev_dir(root), db_path, "requests", kind, note, submitted_by, created_at)
