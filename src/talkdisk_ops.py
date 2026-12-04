"""The fixed catalog of operations the PROD agent will run. Nothing else is accepted.

    sql.select         one read-only SELECT on a configured SQL Server host
    file.list          list a folder on the prod VM with metadata
    file.exists        does a path (or glob) exist on the prod VM, with metadata
    file.wait          poll until a path (or glob) exists [and its size is stable]
    blob.list          list blobs in a container (size, timestamps, tier, lease)
    blob.show          one blob's properties: size, timestamps, status, lease
    blob.exists        does a blob exist
    blob.wait          poll until a blob exists
    blob.break_lease   break the lease on a blob   (the only write operation)
    blob.head          first N lines (max 100) of a text blob
    blob.read          whole text blob, up to a size cap
    blob.parquet       schema, row count and first rows of a parquet blob (needs pyarrow)
    blob.parquet_stats schema, row count and per-column min/max/null counts from the parquet footer only
                       (downloads just the last bytes of the blob, not the whole file; needs pyarrow)
    delta.info         Delta table version, schema, partitions, recent history
    delta.head         first rows of a Delta table (needs the `deltalake` package)
    powershell.run     run a PowerShell script   (needs human approval on prod when
                       the agent runs with --approval manual, the default)
    agent.update       deploy a signed code package from <root>/updates and restart the agent
                       (signature = TALKDISK_UPDATE_KEY, see talkdisk_update.py; not schedulable)

Both sides import this module: DEV validates arguments before submitting, PROD
validates again and executes. Run on prod by the agent as:
    python src/talkdisk_ops.py --job job.json
Manual use on prod:
    python src/talkdisk_ops.py --op file.list --args '{"path": "D:\\\\landing"}'
    python src/talkdisk_ops.py --list-ops

Guard rails, configured in the prod .env (same file as the SQL credentials):
    TALKDISK_FILE_ROOTS=D:\\landing;E:\\exports    file.* only inside these folders (* = any folder)
    TALKDISK_BLOB_ACCOUNTS=mystorageacct,other     blob.* / delta.* only these accounts (* = any account)
    TALKDISK_BLOB_DEFAULT_ACCOUNT=mystorageacct    used when no url/account is given (optional; a single
                                                   entry in TALKDISK_BLOB_ACCOUNTS is the default otherwise)
    TALKDISK_BLOB_DEFAULT_CONTAINER=mycontainer    used when no url/container is given (optional)
blob.* / delta.* accept `url` (https://<account>.blob.core.windows.net/<container>/<blob>) instead of
account/container/name; the account from the URL must still be in TALKDISK_BLOB_ACCOUNTS.
    TALKDISK_MAX_DOWNLOAD_MB=200                   cap for parquet downloads (default 200)
Blob access uses `az ... --auth-mode login` (the identity from `az login` on prod).

Exit codes: 0 ok, 1 condition not met (wait timed out), 3 rejected by a guard
rail, 4 configuration problem, 5 runtime error (e.g. az failed).
"""

import argparse
import base64
import datetime as _dt
import decimal
import fnmatch
import glob
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid

import talkdisk_common as tc
import talkdisk_sql
import talkdisk_update

EXIT_OK, EXIT_NOT_MET, EXIT_REJECTED, EXIT_CONFIG, EXIT_RUNTIME = 0, 1, 3, 4, 5
MAX_LINES = 100
MAX_ROWS = 100
MAX_ITEMS = 5000
MAX_WAIT_SEC = 3600
MAX_LOGGED_SCRIPT_LINES = 2000   # PowerShell output lines copied to the live log
DEFAULT_READ_BYTES = 1_000_000
MAX_READ_BYTES = 5_000_000


def progress(msg):
    """Append a line to the job's live log (jobs/<id>/log.log on the share) when run by the prod agent
    (TALKDISK_LOG_FILE). Silent otherwise. Never raises: logging must not break an operation."""
    path = os.environ.get("TALKDISK_LOG_FILE")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write("%s %s\n" % (_dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds"),
                                  str(msg).replace("\n", " | ")[:1000]))
    except OSError:
        pass


class OpRejected(ValueError):
    """Unknown operation, bad arguments, or outside an allowlist."""


class OpMissingInfo(OpRejected):
    """A required value is missing and no default is configured: the caller (harness) should ask the user.
    `missing` lists the argument names to ask for."""

    def __init__(self, message, missing):
        super().__init__(message)
        self.missing = list(missing)


class OpConfigError(RuntimeError):
    """Prod is missing configuration or a dependency."""


class OpRuntimeError(RuntimeError):
    """The operation was allowed but failed while running."""


class ScriptFailed(Exception):
    """A script ran but exited non-zero; carries stdout/stderr."""

    def __init__(self, payload):
        super().__init__("script failed")
        self.payload = payload


class ConditionNotMet(Exception):
    """A wait ended without the condition being met; carries the result payload."""

    def __init__(self, payload):
        super().__init__("condition not met")
        self.payload = payload


# ------------------------------------------------------------------ helpers

def _iso_ts(epoch):
    return _dt.datetime.fromtimestamp(epoch, _dt.timezone.utc).isoformat(timespec="seconds")


def _jsonable(v):
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if v == v and v not in (float("inf"), float("-inf")) else str(v)
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, (_dt.datetime, _dt.date, _dt.time)):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray, memoryview)):
        return "base64:" + base64.b64encode(bytes(v)).decode("ascii")
    if isinstance(v, uuid.UUID):
        return str(v)
    return str(v)


def _env_list(name, sep):
    talkdisk_sql._ensure_env()
    return [x.strip() for x in re.split(sep, os.environ.get(name, "")) if x.strip()]


# ------------------------------------------------------------ argument specs
# Each op: {"args": {name: (type, required, default, check)}, "write": bool}
# check(value) -> normalised value, or raise OpRejected.

def _clamp(lo, hi):
    def check(v):
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise OpRejected("must be a number")
        if not lo <= v <= hi:
            raise OpRejected("must be between %s and %s" % (lo, hi))
        return v
    return check


_SAFE_TEXT = re.compile(r'^[^\x00-\x1f&|<>^%"`]*$')  # also blocks cmd.exe metacharacters (az is az.cmd)


# Blob names may also contain "|" (real exports use it, e.g. "MSPAY USDT_UAB|2026-11.csv"). That is only
# safe because _az() double-quotes such arguments for cmd.exe; every other metacharacter stays blocked.
_SAFE_BLOB_TEXT = re.compile(r'^[^\x00-\x1f&<>^%"`]*$')


def _safe_text(maxlen, allow_pipe=False):
    def check(v):
        if not isinstance(v, str):
            raise OpRejected("must be a string")
        if len(v) > maxlen:
            raise OpRejected("longer than %d characters" % maxlen)
        if not (_SAFE_BLOB_TEXT if allow_pipe else _SAFE_TEXT).match(v):
            raise OpRejected("contains a character that is not allowed (& | < > ^ %% \" ` or control)")
        return v
    return check


def _account(v):
    if not isinstance(v, str) or not re.fullmatch(r"[a-z0-9]{3,24}", v):
        raise OpRejected("storage account name must be 3-24 lowercase letters/digits")
    allowed = _env_list("TALKDISK_BLOB_ACCOUNTS", r"[,;\s]+")
    if not allowed:
        raise OpConfigError("no storage accounts allowed: set TALKDISK_BLOB_ACCOUNTS in the prod .env")
    if "*" not in allowed and v not in allowed:
        raise OpRejected("storage account %r is not in TALKDISK_BLOB_ACCOUNTS (%s)" % (v, ", ".join(allowed)))
    return v


def _container(v):
    if not isinstance(v, str) or not re.fullmatch(r"(?!.*--)[a-z0-9][a-z0-9-]{1,61}[a-z0-9]|\$root|\$web", v):
        raise OpRejected("invalid container name")
    return v


def _blob_name(v):
    v = _safe_text(1024, allow_pipe=True)(v)
    if not v or v.startswith("/"):
        raise OpRejected("blob name must be non-empty and not start with '/'")
    return v


def _prefix(v):
    return _safe_text(1024, allow_pipe=True)(v)


def _columns(v):
    if v is None:
        return None
    if not isinstance(v, list) or not all(isinstance(c, str) and c for c in v) or len(v) > 200:
        raise OpRejected("columns must be a list of up to 200 column names")
    return v


def _query(v):
    try:
        return talkdisk_sql.validate_select(v)
    except talkdisk_sql.QueryNotAllowed as exc:
        raise OpRejected(str(exc)) from None


def _params(v):
    if v is None:
        return None
    if not isinstance(v, list) or len(v) > 100 or not all(
            x is None or isinstance(x, (str, int, float, bool)) for x in v):
        raise OpRejected("params must be a list of up to 100 scalar values")
    return v


def _local_path(v):
    """Path on the prod VM; must be inside one of TALKDISK_FILE_ROOTS."""
    if not isinstance(v, str) or not v.strip() or "\x00" in v or len(v) > 1024:
        raise OpRejected("path must be a non-empty string")
    roots = _env_list("TALKDISK_FILE_ROOTS", r";" if os.name == "nt" else r"[;:]")
    if not roots:
        raise OpConfigError("no folders allowed: set TALKDISK_FILE_ROOTS in the prod .env")
    # Resolve symlinks / '..' on the non-wildcard part so a glob cannot escape.
    head = re.split(r"[*?\[]", v, maxsplit=1)[0]
    base = os.path.dirname(head) if head != v else v
    real = os.path.normcase(os.path.realpath(base or "."))
    for r in roots:
        if r == "*":  # wildcard: any folder on the VM (the '..'-in-glob check below still applies)
            if ".." in re.split(r"[\\/]", v[len(head):]):
                raise OpRejected("'..' is not allowed inside a wildcard pattern")
            return v
        rr = os.path.normcase(os.path.realpath(r))
        if real == rr or real.startswith(rr.rstrip("\\/") + os.sep):
            if ".." in re.split(r"[\\/]", v[len(head):]):
                raise OpRejected("'..' is not allowed inside a wildcard pattern")
            return v
    raise OpRejected("path %r is outside the allowed folders (TALKDISK_FILE_ROOTS: %s)" % (v, "; ".join(roots)))


def _script(v):
    if not isinstance(v, str) or not v.strip():
        raise OpRejected("script must be a non-empty string")
    if len(v) > 100_000:
        raise OpRejected("script longer than 100000 characters")
    return v


_BOOL = (bool, False, None, None)
# account/container are optional in the schema: they can come from `url`, and account falls back to the
# prod default (see _resolve_blob_target). Missing ones are reported there with a clear message.
_ACCT = {"account": (str, False, None, _account), "container": (str, False, None, _container)}
_WAIT = {"timeout_sec": ((int, float), False, 300, _clamp(1, MAX_WAIT_SEC)),
         "poll_sec": ((int, float), False, 10, _clamp(1, 600))}

def _package_name(v):
    if not talkdisk_update.valid_package_name(v):
        raise OpRejected("must be a plain file name like talkdisk-0.5.0-abc123def456.zip (built by `build_update`)")
    return v


def _sha256_hex(v):
    if not re.fullmatch(r"[0-9a-fA-F]{64}", v):
        raise OpRejected("must be a 64-character hex SHA-256")
    return v.lower()


OPS = {
    "sql.select": {"args": {
        "host": (str, True, None, _safe_text(255)),
        "query": (str, True, None, _query),
        "database": (str, False, None, _safe_text(128)),
        "params": (list, False, None, _params),
        "max_rows": (int, False, 1000, _clamp(1, 100_000)),
    }},
    "file.list": {"args": {
        "path": (str, True, None, _local_path),
        "pattern": (str, False, "*", _safe_text(255)),
        "recursive": _BOOL,
        "include_dirs": (bool, False, True, None),
        "max_items": (int, False, 1000, _clamp(1, MAX_ITEMS)),
    }},
    "file.exists": {"args": {"path": (str, True, None, _local_path)}},
    "file.wait": {"args": dict({
        "path": (str, True, None, _local_path),
        "min_size": (int, False, 0, _clamp(0, 10 ** 15)),
        "stable_sec": ((int, float), False, 0, _clamp(0, 3600)),
    }, **_WAIT)},
    "blob.list": {"args": dict(_ACCT, **{
        "prefix": (str, False, "", _prefix),
        "max_items": (int, False, 1000, _clamp(1, MAX_ITEMS)),
    })},
    "blob.show": {"args": dict(_ACCT, name=(str, True, None, _blob_name))},
    "blob.exists": {"args": dict(_ACCT, name=(str, True, None, _blob_name))},
    "blob.wait": {"args": dict(dict(_ACCT, name=(str, True, None, _blob_name)), **_WAIT)},
    "blob.break_lease": {"write": True, "args": dict(_ACCT, **{
        "name": (str, True, None, _blob_name),
        "break_period": (int, False, 0, _clamp(0, 60)),
    })},
    "blob.head": {"args": dict(_ACCT, **{
        "name": (str, True, None, _blob_name),
        "lines": (int, False, MAX_LINES, _clamp(1, MAX_LINES)),
        "max_bytes": (int, False, 262_144, _clamp(1024, MAX_READ_BYTES)),
    })},
    "blob.read": {"args": dict(_ACCT, **{
        "name": (str, True, None, _blob_name),
        "max_bytes": (int, False, DEFAULT_READ_BYTES, _clamp(1, MAX_READ_BYTES)),
    })},
    "blob.parquet": {"args": dict(_ACCT, **{
        "name": (str, True, None, _blob_name),
        "rows": (int, False, 20, _clamp(0, MAX_ROWS)),
        "columns": (list, False, None, _columns),
    })},
    "blob.parquet_stats": {"args": dict(_ACCT, **{
        "name": (str, True, None, _blob_name),
        "columns": (list, False, None, _columns),
    })},
    "delta.info": {"args": dict(_ACCT, **{
        "path": (str, True, None, _blob_name),
        "history": (int, False, 10, _clamp(0, 100)),
    })},
    "delta.head": {"args": dict(_ACCT, **{
        "path": (str, True, None, _blob_name),
        "rows": (int, False, 20, _clamp(1, MAX_ROWS)),
        "columns": (list, False, None, _columns),
        "version": (int, False, None, _clamp(0, 10 ** 9)),
    })},
    # Free-form code. Gated by human approval on prod (prod_agent --approval manual).
    "powershell.run": {"write": True, "approval": True, "args": {
        "script": (str, True, None, _script),
        "timeout_sec": ((int, float), False, 3600, _clamp(1, 3 * 3600)),
    }},
    # Code deployment. The signature (not an approval) is the gate; one-off: never run from a schedule.
    "agent.update": {"write": True, "one_off": True, "args": {
        "package": (str, True, None, _package_name),
        "sha256": (str, False, None, _sha256_hex),
        "force": (bool, False, False, None),
    }},
}


_BLOB_URL_HOST = re.compile(r"^([a-z0-9]{3,24})\.blob\.core\.windows\.net$")


def _blob_name_key(op):
    return "prefix" if op == "blob.list" else "path" if op.startswith("delta.") else "name"


def _expand_blob_url(op, args):
    """Fill account / container / name|path|prefix from args['url'] (and drop it).

    Accepts https://<account>.blob.core.windows.net/<container>/<blob...>. Percent-escapes are decoded
    ('%20' -> ' ', '%7C' -> '|'); the decoded values then go through the normal validation and, for the
    account, the TALKDISK_BLOB_ACCOUNTS allowlist, so a URL can never reach an account prod doesn't allow.
    URLs carrying a query string (SAS token) or fragment are rejected: secrets never travel in jobs."""
    url = args.pop("url", None)
    if url is None:
        return args
    if not isinstance(url, str):
        raise OpRejected("%s: url must be a string" % op)
    u = urllib.parse.urlsplit(url.strip())
    m = _BLOB_URL_HOST.match((u.hostname or "").lower()) if u.scheme == "https" and not u.port else None
    if not m:
        raise OpRejected("%s: url must look like https://<account>.blob.core.windows.net/<container>/<blob>" % op)
    if u.query or u.fragment or u.username or u.password:
        raise OpRejected("%s: url must not contain a query string / SAS token, fragment or credentials" % op)
    container, _, rest = u.path.lstrip("/").partition("/")
    derived = {"account": m.group(1), "container": urllib.parse.unquote(container)}
    if rest:
        derived[_blob_name_key(op)] = urllib.parse.unquote(rest)
    for key, value in derived.items():
        if args.get(key) is not None and args[key] != value:
            raise OpRejected("%s: %s=%r conflicts with the url (%r)" % (op, key, args[key], value))
        args[key] = value
    return args


def _resolve_blob_target(op, out, prod_config, sources=None):
    """After validation: account falls back to TALKDISK_BLOB_DEFAULT_ACCOUNT, else the only entry of
    TALKDISK_BLOB_ACCOUNTS; container falls back to TALKDISK_BLOB_DEFAULT_CONTAINER. Only prod has those
    variables, so on DEV a missing account is left for prod. Every fallback used is recorded in `sources`
    ({"account": "<where it came from>", ...}) so the job log can say which file is really accessed.
    A value that is missing with no default raises OpMissingInfo (the harness should ask the user)."""
    if "account" not in out or not prod_config:
        return
    sources = sources if sources is not None else {}
    if out.get("account") is None:
        default = (os.environ.get("TALKDISK_BLOB_DEFAULT_ACCOUNT") or "").strip()
        src = "TALKDISK_BLOB_DEFAULT_ACCOUNT"
        allowed = _env_list("TALKDISK_BLOB_ACCOUNTS", r"[,;\s]+")
        if not default and len(allowed) == 1 and allowed[0] != "*":
            default, src = allowed[0], "the only account in TALKDISK_BLOB_ACCOUNTS"
        if not default:
            raise OpMissingInfo(
                "%s: MISSING INFO - storage account not given, and no default is configured on prod "
                "(TALKDISK_BLOB_DEFAULT_ACCOUNT unset, TALKDISK_BLOB_ACCOUNTS does not list exactly one account). "
                "Ask the user for the storage account, or pass a url that includes it." % op, ["account"])
        out["account"] = _account(default)  # the default must pass the allowlist too
        sources["account"] = src
    if out.get("container") is None:
        default = (os.environ.get("TALKDISK_BLOB_DEFAULT_CONTAINER") or "").strip()
        if not default:
            raise OpMissingInfo(
                "%s: MISSING INFO - container not given, and no default is configured on prod "
                "(TALKDISK_BLOB_DEFAULT_CONTAINER unset). Ask the user for the container, or pass a url that "
                "includes it." % op, ["container"])
        out["container"] = _container(default)
        sources["container"] = "TALKDISK_BLOB_DEFAULT_CONTAINER"


def validate_job(op, args, prod_config=True, sources=None):
    """Return normalised args for `op`, or raise OpRejected / OpConfigError.

    prod_config=False (used on DEV): allowlists that only exist in the prod .env
    (TALKDISK_FILE_ROOTS, TALKDISK_BLOB_ACCOUNTS) are skipped; every other check
    still applies. PROD always validates with prod_config=True.
    `sources`, if given, is filled with the defaults that were applied (see _resolve_blob_target).
    """
    spec = OPS.get(op)
    if spec is None:
        raise OpRejected("unknown operation %r (allowed: %s)" % (op, ", ".join(sorted(OPS))))
    args = dict(args or {})
    if op.startswith(("blob.", "delta.")):
        args = _expand_blob_url(op, args)
    unknown = set(args) - set(spec["args"])
    if unknown:
        raise OpRejected("%s: unknown argument(s) %s" % (op, ", ".join(sorted(unknown))))
    out = {}
    for name, (typ, required, default, check) in spec["args"].items():
        if args.get(name) is None:
            if required:
                raise OpRejected("%s: argument %r is required" % (op, name))
            out[name] = default
            continue
        v = args[name]
        if typ is not None and not isinstance(v, typ):
            raise OpRejected("%s: argument %r has the wrong type" % (op, name))
        try:
            out[name] = check(v) if check else v
        except OpRejected as exc:
            raise OpRejected("%s: %s %s" % (op, name, exc)) from None
        except OpConfigError:
            if prod_config:
                raise
            out[name] = v  # allowlist lives on prod; prod re-checks
    _resolve_blob_target(op, out, prod_config, sources)
    return out


def wait_seconds(op, args):
    """How long an op may block on its own (dev uses this to size the job timeout)."""
    if op.endswith(".wait") or op == "powershell.run":
        default = 3600 if op == "powershell.run" else 300
        return float((args or {}).get("timeout_sec") or default)
    return 0.0


def is_one_off(op):
    """Operations that must never run from a cron schedule (code deployment)."""
    return bool(OPS.get(op, {}).get("one_off"))


def needs_approval(op):
    return bool(OPS.get(op, {}).get("approval"))


# ---------------------------------------------------------------- file ops

def _file_meta(path):
    st = os.stat(path)
    return {"path": path, "name": os.path.basename(path.rstrip("\\/")) or path,
            "is_dir": os.path.isdir(path), "size": st.st_size,
            "modified": _iso_ts(st.st_mtime),
            # st_ctime is creation time on Windows, metadata-change time elsewhere
            "created" if os.name == "nt" else "changed": _iso_ts(st.st_ctime)}


def _expand(path):
    if re.search(r"[*?\[]", path):
        return sorted(glob.glob(path))
    return [path] if os.path.exists(path) else []


def op_file_list(a):
    root = a["path"]
    try:
        st = os.stat(root)  # unlike os.path.isdir, this tells us WHY (WinError 53/67 = share not found, 5 = access denied)
    except OSError as exc:
        raise OpRuntimeError("cannot access folder %s: %s (agent runs as %s)" % (
            root, exc, os.environ.get("USERNAME") or os.environ.get("USER") or "?")) from None
    if not stat.S_ISDIR(st.st_mode):
        raise OpRuntimeError("not a folder: %s" % root)
    items, truncated = [], False
    walker = os.walk(root) if a["recursive"] else [(root, *_split_dir(root))]
    for dirpath, dirnames, filenames in walker:
        names = ([(d, True) for d in sorted(dirnames)] if a["include_dirs"] else []) + \
                [(f, False) for f in sorted(filenames)]
        for name, _ in names:
            if not fnmatch.fnmatch(name, a["pattern"]):
                continue
            if len(items) >= a["max_items"]:
                truncated = True
                break
            try:
                items.append(_file_meta(os.path.join(dirpath, name)))
            except OSError:
                continue  # vanished or unreadable
        if truncated:
            break
    return {"path": root, "count": len(items), "truncated": truncated, "items": items}


def _split_dir(root):
    dirs, files = [], []
    for e in os.scandir(root):
        (dirs if e.is_dir() else files).append(e.name)
    return dirs, files


def op_file_exists(a):
    matches = _expand(a["path"])
    metas = []
    for m in matches[:MAX_LINES]:
        try:
            metas.append(_file_meta(m))
        except OSError:
            pass
    return {"path": a["path"], "exists": bool(metas), "match_count": len(matches), "matches": metas}


def op_file_wait(a):
    t0 = time.time()
    deadline = t0 + a["timeout_sec"]
    last_sig, stable_since = None, None
    while True:
        metas = []
        for m in _expand(a["path"]):
            try:
                meta = _file_meta(m)
            except OSError:
                continue
            if meta["is_dir"] or meta["size"] >= a["min_size"]:
                metas.append(meta)
        if metas:
            sig = [(m["path"], m["size"], m["modified"]) for m in metas]
            if not a["stable_sec"]:
                return {"found": True, "waited_sec": round(time.time() - t0, 1), "matches": metas[:MAX_LINES]}
            if sig != last_sig:
                last_sig, stable_since = sig, time.time()
            elif time.time() - stable_since >= a["stable_sec"]:
                return {"found": True, "stable": True, "waited_sec": round(time.time() - t0, 1),
                        "matches": metas[:MAX_LINES]}
        else:
            last_sig = stable_since = None
        progress("file.wait: %s match(es) for %s, waited %ss of %ss" % (
            len(metas), a["path"], round(time.time() - t0, 1), a["timeout_sec"]))
        if time.time() >= deadline:
            raise ConditionNotMet({"found": bool(metas), "stable": False if metas else None,
                                   "waited_sec": round(time.time() - t0, 1), "path": a["path"],
                                   "matches": metas[:MAX_LINES]})
        time.sleep(min(a["poll_sec"], max(0.1, deadline - time.time())))


# ---------------------------------------------------------------- blob ops

def _win_cmdline(cmd):
    """Command line for cmd.exe (az is az.cmd). list2cmdline only quotes arguments with whitespace, but a
    '|' outside double quotes is a pipe to cmd.exe, so any argument containing one is always quoted."""
    parts = []
    for a in cmd:
        q = subprocess.list2cmdline([a])
        if "|" in a and not q.startswith('"'):
            q = '"%s"' % (a + "\\" * (len(a) - len(a.rstrip("\\"))))  # double trailing backslashes
        parts.append(q)
    return " ".join(parts)


def _az(args, expect_json=True, timeout=300):
    exe = shutil.which("az")
    if not exe:
        raise OpConfigError("Azure CLI (az) not found on PATH")
    cmd = [exe] + args + ["--auth-mode", "login", "--only-show-errors"] + (["-o", "json"] if expect_json else [])
    what = "az " + " ".join(args[:3])
    if os.name == "nt":
        cmd = _win_cmdline(cmd)
    progress("%s ..." % what)
    t0 = time.time()
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                              timeout=timeout, stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        progress("%s TIMED OUT after %ss" % (what, timeout))
        raise OpRuntimeError("az timed out after %ss" % timeout) from None
    progress("%s exit=%s in %.1fs" % (what, proc.returncode, time.time() - t0))
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        progress("%s ERROR: %s" % (what, err[-600:]))
        if "az login" in err or "AADSTS" in err:
            raise OpConfigError("az is not logged in on prod (run `az login --use-device-code`): %s" % err[-500:])
        raise OpRuntimeError("az failed (exit %s): %s" % (proc.returncode, err[-1500:]))
    if not expect_json:
        return proc.stdout
    try:
        return json.loads(proc.stdout) if proc.stdout.strip() else None
    except ValueError:
        raise OpRuntimeError("az returned non-JSON output: %s" % proc.stdout[:500]) from None


def _loc(a, name_key="name"):
    out = ["--account-name", a["account"], "--container-name", a["container"]]
    if name_key and a.get(name_key) is not None:
        out += ["--name", a[name_key]]
    return out


def _blob_summary(b):
    p = b.get("properties") or {}
    lease = p.get("lease") or {}
    cs = p.get("contentSettings") or {}
    copy = p.get("copy") or {}
    return {
        "name": b.get("name"),
        "size": p.get("contentLength"),
        "last_modified": p.get("lastModified"),
        "created": p.get("creationTime"),
        "content_type": cs.get("contentType"),
        "blob_type": p.get("blobType") or b.get("blobType"),
        "tier": p.get("blobTier"),
        "archive_status": p.get("archiveStatus") or p.get("rehydrationStatus"),
        "deleted": b.get("deleted"),
        "copy_status": copy.get("status"),
        "server_encrypted": p.get("serverEncrypted"),
        "etag": p.get("etag"),
        "lease": {"status": lease.get("status"), "state": lease.get("state"),
                  "duration": lease.get("duration")},
    }


def op_blob_list(a):
    res = _az(["storage", "blob", "list"] + _loc(a, None) +
              (["--prefix", a["prefix"]] if a["prefix"] else []) +
              ["--num-results", str(a["max_items"])]) or []
    items = [_blob_summary(b) for b in res]
    return {"account": a["account"], "container": a["container"], "prefix": a["prefix"],
            "count": len(items), "truncated": len(items) >= a["max_items"], "items": items}


def op_blob_show(a):
    return dict(_blob_summary(_az(["storage", "blob", "show"] + _loc(a)) or {}),
                account=a["account"], container=a["container"])


def op_blob_exists(a):
    res = _az(["storage", "blob", "exists"] + _loc(a)) or {}
    return {"account": a["account"], "container": a["container"], "name": a["name"],
            "exists": bool(res.get("exists"))}


def op_blob_wait(a):
    t0 = time.time()
    deadline = t0 + a["timeout_sec"]
    while True:
        if op_blob_exists(a)["exists"]:
            return dict(op_blob_show(a), found=True, waited_sec=round(time.time() - t0, 1))
        progress("blob.wait: %s not there yet, waited %ss of %ss" % (
            a["name"], round(time.time() - t0, 1), a["timeout_sec"]))
        if time.time() >= deadline:
            raise ConditionNotMet({"found": False, "name": a["name"], "waited_sec": round(time.time() - t0, 1)})
        time.sleep(min(a["poll_sec"], max(0.1, deadline - time.time())))


def op_blob_break_lease(a):
    before = op_blob_show(a)["lease"]
    _az(["storage", "blob", "lease", "break", "--account-name", a["account"],
         "--container-name", a["container"], "--blob-name", a["name"],
         "--lease-break-period", str(a["break_period"])], expect_json=False)
    after = op_blob_show(a)["lease"]
    return {"account": a["account"], "container": a["container"], "name": a["name"],
            "lease_before": before, "lease_after": after}


def _download(a, path, max_bytes=None, start=0):
    args = ["storage", "blob", "download"] + _loc(a) + ["--file", path, "--no-progress", "--overwrite"]
    if max_bytes:
        args += ["--start-range", str(start), "--end-range", str(start + max_bytes - 1)]
    _az(args, expect_json=False, timeout=1800)


def _download_bytes(a, max_bytes):
    with tc.tempdir() as d:
        p = os.path.join(d, "blob.bin")
        _download(a, p, max_bytes)
        with open(p, "rb") as fh:
            return fh.read(max_bytes)


def _decode(data):
    if b"\x00" in data[:8192]:
        raise OpRejected("blob looks binary; use blob.parquet / delta.* for data files")
    return data.decode("utf-8-sig", errors="replace")


def op_blob_head(a):
    meta = op_blob_show(a)
    data = _download_bytes(a, min(a["max_bytes"], meta["size"] or a["max_bytes"]) or 1)
    text = _decode(data)
    lines = text.splitlines()
    partial_last = len(data) < (meta["size"] or 0) and not text.endswith(("\n", "\r"))
    if partial_last and len(lines) > a["lines"]:
        partial_last = False
    out = lines[:a["lines"]]
    return {"name": a["name"], "size": meta["size"], "last_modified": meta["last_modified"],
            "lines_returned": len(out), "last_line_partial": bool(partial_last and len(out) == len(lines)),
            "lines": out}


def op_blob_read(a):
    meta = op_blob_show(a)
    size = meta["size"] or 0
    data = _download_bytes(a, max(1, min(a["max_bytes"], size or 1)))
    return {"name": a["name"], "size": size, "last_modified": meta["last_modified"],
            "truncated": size > len(data), "bytes_returned": len(data), "text": _decode(data)}


def _max_download():
    talkdisk_sql._ensure_env()
    try:
        return int(float(os.environ.get("TALKDISK_MAX_DOWNLOAD_MB", "200")) * 1024 * 1024)
    except ValueError:
        return 200 * 1024 * 1024


def _arrow_rows(table, n):
    t = table.slice(0, n)
    cols = t.column_names
    data = t.to_pydict()
    return cols, [[_jsonable(data[c][i]) for c in cols] for i in range(t.num_rows)]


def op_blob_parquet(a):
    try:
        import pyarrow.parquet as pq
    except ImportError:
        raise OpConfigError("pyarrow is not installed on prod (pip install pyarrow)") from None
    meta = op_blob_show(a)
    if (meta["size"] or 0) > _max_download():
        raise OpRejected("blob is %s bytes, over TALKDISK_MAX_DOWNLOAD_MB" % meta["size"])
    with tc.tempdir() as d:
        p = os.path.join(d, "data.parquet")
        _download(a, p)
        pf = pq.ParquetFile(p)
        schema = [{"name": f.name, "type": str(f.type), "nullable": f.nullable} for f in pf.schema_arrow]
        cols, rows = [], []
        if a["rows"]:
            names = [f["name"] for f in schema]
            missing = [c for c in (a["columns"] or []) if c not in names]
            if missing:
                raise OpRejected("unknown column(s): %s" % ", ".join(missing))
            batch = next(pf.iter_batches(batch_size=a["rows"], columns=a["columns"]), None)
            if batch is not None:
                import pyarrow as pa
                cols, rows = _arrow_rows(pa.Table.from_batches([batch]), a["rows"])
        return {"name": a["name"], "size": meta["size"], "last_modified": meta["last_modified"],
                "num_rows": pf.metadata.num_rows, "num_row_groups": pf.metadata.num_row_groups,
                "schema": schema, "columns": cols, "rows": rows}


_STAT_TAIL = 65_536          # first guess for the parquet footer size (bytes)
_STAT_TEXT = 40              # min/max strings are cut to this many characters


class _TailFile(io.RawIOBase):
    """Read-only file of `size` bytes of which only the last len(tail) bytes are present.
    Enough for pyarrow to read a parquet footer; reading anything earlier raises."""

    def __init__(self, size, tail):
        self.size, self.tail, self.pos = size, tail, size
        self.start = size - len(tail)

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, off, whence=0):
        self.pos = {0: off, 1: self.pos + off, 2: self.size + off}[whence]
        return self.pos

    def readinto(self, b):
        n = max(0, min(len(b), self.size - self.pos))
        if n and self.pos < self.start:
            raise OpRuntimeError("parquet footer is larger than the bytes fetched")
        lo = self.pos - self.start
        b[:n] = self.tail[lo:lo + n]
        self.pos += n
        return n


def _stat_value(v):
    v = _jsonable(v)
    return v[:_STAT_TEXT] + "..." if isinstance(v, str) and len(v) > _STAT_TEXT else v


def _parquet_footer(a, size):
    """Fetch only the footer: the last 64 KB, and more if the footer says it is bigger."""
    with tc.tempdir() as d:
        p = os.path.join(d, "tail.bin")
        want = min(size, _STAT_TAIL)
        for _ in range(2):
            _download(a, p, want, start=size - want)
            with open(p, "rb") as fh:
                tail = fh.read()
            if tail[-4:] != b"PAR1":
                raise OpRejected("not a parquet file (no PAR1 magic at the end)")
            flen = int.from_bytes(tail[-8:-4], "little") + 8
            if flen <= len(tail) or len(tail) >= size:
                return tail
            want = min(size, flen)
        raise OpRuntimeError("could not read the parquet footer")


def op_blob_parquet_stats(a):
    try:
        import pyarrow.parquet as pq
    except ImportError:
        raise OpConfigError("pyarrow is not installed on prod (pip install pyarrow)") from None
    meta = op_blob_show(a)
    size = meta["size"] or 0
    if size < 12:
        raise OpRejected("blob is %s bytes, too small to be a parquet file" % size)
    md = pq.read_metadata(_TailFile(size, _parquet_footer(a, size)))
    names = [md.schema.column(i).path for i in range(md.num_columns)]
    missing = [c for c in (a["columns"] or []) if c not in names]
    if missing:
        raise OpRejected("unknown column(s): %s" % ", ".join(missing))
    cols = []
    for i, name in enumerate(names):
        if a["columns"] and name not in a["columns"]:
            continue
        sc = md.schema.column(i)
        c = {"name": name, "type": str(sc.physical_type), "logical_type": str(sc.logical_type),
             "compression": None, "null_count": 0, "min": None, "max": None, "stats_complete": True,
             "distinct_count": None, "compressed_bytes": 0, "uncompressed_bytes": 0}
        for g in range(md.num_row_groups):
            cc = md.row_group(g).column(i)
            c["compression"] = cc.compression
            c["compressed_bytes"] += cc.total_compressed_size
            c["uncompressed_bytes"] += cc.total_uncompressed_size
            st = cc.statistics
            if st is None:
                c["stats_complete"] = False
                continue
            if st.has_null_count:
                c["null_count"] += st.null_count
            else:
                c["stats_complete"] = False
            if st.has_min_max:
                lo, hi = st.min, st.max
                c["min"] = lo if c["min"] is None or lo < c["min"] else c["min"]
                c["max"] = hi if c["max"] is None or hi > c["max"] else c["max"]
            elif st.null_count != cc.num_values:
                c["stats_complete"] = False
            if md.num_row_groups == 1 and st.distinct_count is not None:
                c["distinct_count"] = st.distinct_count
        c["min"], c["max"] = _stat_value(c["min"]), _stat_value(c["max"])
        cols.append(c)
    return {"name": a["name"], "size": size, "last_modified": meta["last_modified"],
            "num_rows": md.num_rows, "num_row_groups": md.num_row_groups, "created_by": md.created_by,
            "bytes_fetched": min(size, _STAT_TAIL) if size <= _STAT_TAIL else "footer only",
            "columns": cols}


def _delta_log_entries(a):
    prefix = a["path"].rstrip("/") + "/_delta_log/"
    blobs = _az(["storage", "blob", "list"] + _loc(a, None) + ["--prefix", prefix,
                "--num-results", "100000"]) or []
    jsons, checkpoints = {}, {}
    for b in blobs:
        base = b["name"][len(prefix):]
        m = re.fullmatch(r"(\d{20})\.json", base)
        if m:
            jsons[int(m.group(1))] = b["name"]
        m = re.fullmatch(r"(\d{20})\.checkpoint(?:\.\d+\.\d+)?\.parquet", base)
        if m:
            checkpoints.setdefault(int(m.group(1)), []).append(b["name"])
    return prefix, jsons, checkpoints


def _read_log(a, name):
    raw = _download_bytes(dict(a, name=name), MAX_READ_BYTES).decode("utf-8", errors="replace")
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def op_delta_info(a):
    prefix, jsons, checkpoints = _delta_log_entries(a)
    if not jsons and not checkpoints:
        raise OpRuntimeError("no Delta log found at %s/%s" % (a["container"], prefix))
    version = max(list(jsons) + list(checkpoints))
    out = {"account": a["account"], "container": a["container"], "path": a["path"],
           "version": version, "log_files": len(jsons),
           "latest_checkpoint": max(checkpoints) if checkpoints else None}
    history, metadata, protocol = [], None, None
    for v in sorted(jsons, reverse=True):
        need_history = len(history) < a["history"]
        if not need_history and metadata is not None:
            break
        if not need_history and len(history) >= a["history"] and v < version - 50:
            break  # don't scan the whole log just for metadata
        for action in _read_log(a, jsons[v]):
            if "commitInfo" in action and need_history:
                ci = action["commitInfo"]
                history.append({"version": v, "timestamp": _iso_ts(ci["timestamp"] / 1000)
                                if isinstance(ci.get("timestamp"), (int, float)) else ci.get("timestamp"),
                                "operation": ci.get("operation"),
                                "parameters": ci.get("operationParameters"),
                                "metrics": ci.get("operationMetrics"),
                                "user": ci.get("userName") or ci.get("userId"),
                                "engine": ci.get("engineInfo")})
            if "metaData" in action and metadata is None:
                metadata = action["metaData"]
            if "protocol" in action and protocol is None:
                protocol = action["protocol"]
    if metadata is None and checkpoints:
        try:
            import pyarrow.parquet as pq
            with tc.tempdir() as d:
                p = os.path.join(d, "cp.parquet")
                _download(dict(a, name=sorted(checkpoints[max(checkpoints)])[0]), p)
                tbl = pq.read_table(p, columns=["metaData", "protocol"]).to_pylist()
                metadata = next((r["metaData"] for r in tbl if r.get("metaData")), None)
                protocol = protocol or next((r["protocol"] for r in tbl if r.get("protocol")), None)
        except ImportError:
            out["schema_note"] = "schema is in a checkpoint; install pyarrow on prod to read it"
    if metadata:
        try:
            fields = json.loads(metadata.get("schemaString") or "{}").get("fields", [])
        except ValueError:
            fields = []
        out.update(table_id=metadata.get("id"), name=metadata.get("name"),
                   description=metadata.get("description"),
                   partition_columns=metadata.get("partitionColumns"),
                   created=_iso_ts(metadata["createdTime"] / 1000) if metadata.get("createdTime") else None,
                   configuration=metadata.get("configuration"),
                   schema=[{"name": f.get("name"), "type": f.get("type") if isinstance(f.get("type"), str)
                            else json.dumps(f.get("type")), "nullable": f.get("nullable")} for f in fields])
    if protocol:
        out["protocol"] = protocol
    out["history"] = history
    return _jsonable(out)


def op_delta_head(a):
    try:
        from deltalake import DeltaTable
    except ImportError:
        raise OpConfigError("the `deltalake` package is not installed on prod (pip install deltalake)") from None
    uri = "abfss://%s@%s.dfs.core.windows.net/%s" % (a["container"], a["account"], a["path"].strip("/"))
    try:
        dt = DeltaTable(uri, version=a["version"], storage_options={"use_azure_cli": "true"})
        ds = dt.to_pyarrow_dataset()
        tbl = ds.head(a["rows"], columns=a["columns"])
    except Exception as exc:  # noqa: BLE001 - surface delta-rs errors as runtime errors
        raise OpRuntimeError("could not read Delta table %s: %s" % (uri, exc)) from None
    cols, rows = _arrow_rows(tbl, a["rows"])
    return {"path": a["path"], "version": dt.version(), "columns": cols, "rows": rows,
            "schema": [{"name": f.name, "type": str(f.type)} for f in ds.schema]}


def op_powershell_run(a):
    import platform
    exe = shutil.which("powershell") if platform.system() == "Windows" else None
    exe = exe or shutil.which("pwsh")
    if not exe:
        raise OpConfigError("PowerShell not found on PATH")
    with tc.tempdir() as d:
        path = os.path.join(d, "job.ps1")
        with open(path, "w", encoding="utf-8-sig") as fh:
            fh.write(a["script"])
        t0 = time.time()
        proc = subprocess.Popen([exe, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
                                 "-File", path], cwd=d, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, encoding="utf-8", errors="replace", stdin=subprocess.DEVNULL)
        chunks = {"stdout": [], "stderr": []}
        logged = [0]

        def pump(stream, name):
            # copy each line to the job's live log (what the Log view shows) and keep it for the result
            for line in stream:
                chunks[name].append(line)
                logged[0] += 1
                if logged[0] <= MAX_LOGGED_SCRIPT_LINES:
                    progress("[ps %s] %s" % (name, line.rstrip("\r\n")))
                elif logged[0] == MAX_LOGGED_SCRIPT_LINES + 1:
                    progress("[ps] more than %d output lines: the rest is only in the result" % MAX_LOGGED_SCRIPT_LINES)

        threads = [threading.Thread(target=pump, args=(proc.stdout, "stdout"), daemon=True),
                   threading.Thread(target=pump, args=(proc.stderr, "stderr"), daemon=True)]
        for t in threads:
            t.start()
        try:
            proc.wait(timeout=a["timeout_sec"])
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            for t in threads:
                t.join(5)
            raise OpRuntimeError("script killed after %ss" % a["timeout_sec"]) from None
        for t in threads:
            t.join()
        progress("powershell exit=%s in %.1fs" % (proc.returncode, time.time() - t0))
    out_text, err_text = "".join(chunks["stdout"]), "".join(chunks["stderr"])
    payload = {"exit_code": proc.returncode, "duration_sec": round(time.time() - t0, 3),
               "stdout": out_text[-900_000:], "stderr": err_text[-50_000:]}
    if proc.returncode != 0:
        raise ScriptFailed(payload)
    return payload


def op_agent_update(a):
    try:
        return talkdisk_update.deploy_from_share(tc.resolve_root(None), a["package"], tc.PROJECT_DIR,
                                                 a.get("sha256"), a.get("force"), say=progress)
    except talkdisk_update.UpdateError as exc:
        raise OpRejected(str(exc)) from None
    except talkdisk_update.UpdateConfigError as exc:
        raise OpConfigError(str(exc)) from None
    except talkdisk_update.UpdateRuntimeError as exc:
        raise OpRuntimeError(str(exc)) from None


def op_sql_select(a):
    try:
        return talkdisk_sql.run_select(a["host"], a["query"], a["database"], a["params"], a["max_rows"])
    except talkdisk_sql.QueryNotAllowed as exc:
        raise OpRejected(str(exc)) from None
    except talkdisk_sql.SqlConfigError as exc:
        raise OpConfigError(str(exc)) from None


HANDLERS = {
    "sql.select": op_sql_select,
    "file.list": op_file_list, "file.exists": op_file_exists, "file.wait": op_file_wait,
    "blob.list": op_blob_list, "blob.show": op_blob_show, "blob.exists": op_blob_exists,
    "blob.wait": op_blob_wait, "blob.break_lease": op_blob_break_lease,
    "blob.head": op_blob_head, "blob.read": op_blob_read, "blob.parquet": op_blob_parquet, "blob.parquet_stats": op_blob_parquet_stats,
    "delta.info": op_delta_info, "delta.head": op_delta_head,
    "powershell.run": op_powershell_run,
    "agent.update": op_agent_update,
}
assert set(HANDLERS) == set(OPS)


def execute(op, args):
    """Validate and run one operation. Returns (exit_code, payload dict)."""
    try:
        a = validate_job(op, args)
        return EXIT_OK, _jsonable(HANDLERS[op](a))
    except ConditionNotMet as exc:
        return EXIT_NOT_MET, _jsonable(exc.payload)
    except ScriptFailed as exc:
        return EXIT_RUNTIME, _jsonable(exc.payload)
    except OpRejected as exc:
        payload = {"error": "rejected", "message": str(exc)}
        if isinstance(exc, OpMissingInfo):
            payload.update(missing=exc.missing, ask_user=True)
        return EXIT_REJECTED, payload
    except OpConfigError as exc:
        return EXIT_CONFIG, {"error": "config", "message": str(exc)}
    except Exception as exc:  # noqa: BLE001
        return EXIT_RUNTIME, {"error": "runtime", "message": "%s: %s" % (type(exc).__name__, exc)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--job", help="JSON file with {op, args} (used by prod_agent)")
    ap.add_argument("--op")
    ap.add_argument("--args", default="{}", help="JSON object of arguments")
    ap.add_argument("--list-ops", action="store_true")
    a = ap.parse_args()
    if a.list_ops:
        for name in sorted(OPS):
            spec = OPS[name]
            args = ", ".join(("%s" if req else "[%s]") % k for k, (_, req, _, _) in spec["args"].items())
            flags = ("   (WRITE)" if spec.get("write") else "") + ("   (APPROVAL)" if spec.get("approval") else "")
            print("%-17s %s%s" % (name, args, flags))
        return 0
    if a.job:
        with open(a.job, "r", encoding="utf-8") as fh:
            job = json.load(fh)
        op, args = job.get("op"), job.get("args")
    else:
        op, args = a.op, json.loads(a.args)
    code, payload = execute(op, args)
    out = json.dumps(payload, ensure_ascii=False)
    is_error_payload = isinstance(payload, dict) and "error" in payload and "message" in payload
    (sys.stderr if is_error_payload else sys.stdout).write(out + "\n")
    return code


if __name__ == "__main__":
    sys.exit(main())
