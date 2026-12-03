"""Databricks CLI on the DEV machine, exposed to the MCP server (tool `dev_databricks`).

The CLI on DEV is authenticated against PROD workspaces through named profiles
(~/.databrickscfg). Every call must name the profile, so several workspaces can coexist:

    login      databricks auth login --host https://adb-<id>.<n>.azuredatabricks.net --profile NAME
               (OAuth in the browser on DEV; a person has to complete it)
    profiles   databricks auth profiles                 (which profiles exist and whether they are valid)
    run        databricks <args...> --profile NAME      e.g. args=["jobs", "list"]

Guard rails (this is production, so the default is read-only):
    * profile names are validated and always injected by us; --profile/--host/--token in args are rejected
    * `run` only accepts read verbs (list*, get*, exists, describe, ls, cat, me, ...); `api` only `get`
    * groups that print or change credentials (auth, configure, secrets, tokens, ...) are blocked
    * TALKDISK_DATABRICKS_ALLOW_WRITE=1 on DEV lifts the read-only verb check (not the group block)
    * TALKDISK_DATABRICKS_PROFILES=a,b optionally restricts which profiles may be used
    * no shell is involved; output is capped; every call is appended to an audit log (no output stored)
"""

import datetime as _dt
import json
import os
import re
import shlex
import shutil
import subprocess

BIN_ENV = "TALKDISK_DATABRICKS_BIN"
WRITE_ENV = "TALKDISK_DATABRICKS_ALLOW_WRITE"
PROFILES_ENV = "TALKDISK_DATABRICKS_PROFILES"
AUDIT_ENV = "TALKDISK_DATABRICKS_AUDIT"

DEFAULT_TIMEOUT = 120
MAX_TIMEOUT = 600
LOGIN_TIMEOUT = 300
MAX_OUTPUT = 200_000

PROFILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
HOST_RE = re.compile(r"^https://[A-Za-z0-9][A-Za-z0-9.-]*\.azuredatabricks\.net/?$")

# Groups that expose or modify credentials / local config, or execute arbitrary code: never via `run`.
BLOCKED_GROUPS = {"auth", "configure", "secrets", "tokens", "token-management", "bundle", "sync",
                  "labs", "ssh", "experimental", "completion"}
# Flags we own. Matched with or without "=value".
BLOCKED_FLAGS = {"--profile", "-p", "--host", "--token", "--client-secret", "--client-id", "--account-id"}
# Verbs that read. Prefix rules: list*, get*.
READ_VERBS = {"exists", "describe", "ls", "cat", "me", "version", "current", "head"}
READ_PREFIXES = ("list", "get")
ACCOUNT_LIKE = {"account"}  # `account users list`: the verb is the third word


class DatabricksRejected(ValueError):
    """Bad arguments or blocked by a guard rail."""


class DatabricksConfigError(RuntimeError):
    """CLI missing or profile not allowed."""


def _binary():
    exe = os.environ.get(BIN_ENV) or shutil.which("databricks")
    if not exe:
        raise DatabricksConfigError(
            "databricks CLI not found on PATH (install it, or set %s)" % BIN_ENV)
    return exe


def check_profile(profile):
    if not isinstance(profile, str) or not PROFILE_RE.match(profile):
        raise DatabricksRejected(
            "profile is required and must match %s (use action=profiles to list them)" % PROFILE_RE.pattern)
    allowed = [p.strip() for p in os.environ.get(PROFILES_ENV, "").split(",") if p.strip()]
    if allowed and profile not in allowed:
        raise DatabricksRejected("profile %r is not allowed here; allowed: %s" % (profile, ", ".join(allowed)))
    return profile


def check_host(host):
    if not isinstance(host, str) or not HOST_RE.match(host.strip()):
        raise DatabricksRejected("host must look like https://adb-<id>.<n>.azuredatabricks.net")
    return host.strip().rstrip("/")


def _words(args):
    """Accept a list of words or one command string; return a clean list of words."""
    if isinstance(args, str):
        try:
            args = shlex.split(args)
        except ValueError as exc:
            raise DatabricksRejected("cannot parse command: %s" % exc)
    if not isinstance(args, list) or not args or not all(isinstance(a, (str, int, float)) for a in args):
        raise DatabricksRejected("args must be a non-empty list of words, e.g. [\"jobs\", \"list\"]")
    words = [str(a) for a in args]
    if words[0] == "databricks":
        words = words[1:]
    if not words:
        raise DatabricksRejected("args is empty")
    return words


def validate_run(args, allow_write=None):
    """Return the validated word list for `databricks <words> --profile X`, or raise DatabricksRejected."""
    words = _words(args)
    if allow_write is None:
        allow_write = os.environ.get(WRITE_ENV) == "1"
    for w in words:
        if w.split("=", 1)[0] in BLOCKED_FLAGS:
            raise DatabricksRejected("%s is set by this tool (use the profile argument)" % w.split("=", 1)[0])
        if any(c in w for c in "\n\r\0"):
            raise DatabricksRejected("control characters are not allowed in arguments")
    pos = []
    for w in words:
        if w.startswith("-"):
            break
        pos.append(w)
    if not pos:
        raise DatabricksRejected("command must start with a group, e.g. [\"clusters\", \"list\"]")
    group = pos[0]
    if group in BLOCKED_GROUPS:
        raise DatabricksRejected("command group %r is blocked (credentials / local config / code execution)" % group)
    if allow_write:
        return words
    vi = 2 if group in ACCOUNT_LIKE else 1
    verb = pos[vi] if len(pos) > vi else ""
    if group == "api":
        if verb.lower() != "get":
            raise DatabricksRejected("read-only mode: only `api get` is allowed")
    elif not (verb in READ_VERBS or verb.startswith(READ_PREFIXES)):
        raise DatabricksRejected(
            "read-only mode: %r is not a read verb (list*, get*, %s). Set %s=1 on DEV to allow writes."
            % (verb or "<none>", ", ".join(sorted(READ_VERBS)), WRITE_ENV))
    return words


def _audit(entry):
    path = os.environ.get(AUDIT_ENV) or os.path.join(
        os.path.dirname(os.environ.get("TALKDISK_DB") or os.path.expanduser("~/.talkdisk/jobs.db")),
        "databricks_audit.log")
    entry = dict(entry, at=_dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds"))
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")
    except OSError:
        pass  # auditing must not break the call


def _exec(cmd, timeout, extra_env=None):
    env = dict(os.environ, DATABRICKS_CLI_DO_NOT_TRACK="1", NO_COLOR="1")
    env.update(extra_env or {})
    for var in ("DATABRICKS_TOKEN", "DATABRICKS_HOST"):  # never let ambient credentials override the profile
        env.pop(var, None)
    try:
        p = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                           timeout=timeout, env=env)
    except subprocess.TimeoutExpired as exc:
        out = (exc.stdout or b"")
        out = out.decode("utf-8", "replace") if isinstance(out, bytes) else out
        return {"exit_code": None, "timed_out": True, "stdout": out[:MAX_OUTPUT],
                "stderr": "timed out after %ss" % timeout}
    res = {"exit_code": p.returncode}
    for key, text in (("stdout", p.stdout), ("stderr", p.stderr)):
        if len(text) > MAX_OUTPUT:
            text, res[key + "_truncated"] = text[:MAX_OUTPUT], len(text)
        res[key] = text
    return res


def _hint(res):
    err = (res.get("stderr") or "").lower()
    if res.get("exit_code") and any(s in err for s in (
            "refresh token", "invalid_grant", "unauthorized", "auth login", "cannot configure default credentials",
            "default auth", "token has expired", "expired")):
        res["hint"] = "profile not authenticated or expired: run dev_databricks action=login with host + profile"
    return res


def run(profile, args, timeout=None, output_json=True):
    """`databricks <args> --profile <profile>`. Returns a dict with exit_code/stdout/stderr."""
    profile = check_profile(profile)
    words = validate_run(args)
    timeout = max(1, min(float(timeout or DEFAULT_TIMEOUT), MAX_TIMEOUT))
    cmd = [_binary()] + words + ["--profile", profile]
    if output_json and not any(w in ("-o", "--output") or w.startswith("--output=") for w in words):
        cmd += ["--output", "json"]
    res = _hint(_exec(cmd, timeout))
    _audit({"action": "run", "profile": profile, "args": words, "exit_code": res.get("exit_code")})
    return res


def login(profile, host, timeout=None):
    """OAuth login in the browser on DEV. Blocks until the person finishes (or timeout)."""
    profile = check_profile(profile)
    host = check_host(host)
    timeout = max(30, min(float(timeout or LOGIN_TIMEOUT), MAX_TIMEOUT))
    res = _exec([_binary(), "auth", "login", "--host", host, "--profile", profile], timeout)
    if res.get("timed_out"):
        res["hint"] = "login was not completed in the browser in time; try again"
    _audit({"action": "login", "profile": profile, "host": host, "exit_code": res.get("exit_code")})
    return res


def profiles(timeout=None):
    """List configured profiles and whether each is valid (no secrets are printed)."""
    cmd = [_binary(), "auth", "profiles", "--output", "json"]
    res = _exec(cmd, max(1, min(float(timeout or 60), MAX_TIMEOUT)))
    _audit({"action": "profiles", "exit_code": res.get("exit_code")})
    return res
