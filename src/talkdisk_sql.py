"""PROD side: read-only SQL Server queries with guard rails.

    from talkdisk_sql import run_select
    res = run_select("sqlprod01", "SELECT TOP 10 name FROM sys.tables", database="Reporting")
    res["columns"], res["rows"], res["truncated"]

CLI (also used by prod_agent for `sql` jobs):

    python src/talkdisk_sql.py --host sqlprod01 --database Reporting "SELECT TOP 5 * FROM dbo.Foo"
    python src/talkdisk_sql.py --check "DELETE FROM dbo.Foo"     # validate only, no connection
    python src/talkdisk_sql.py --list-hosts                       # hosts with credentials configured

Credentials come from environment variables, loaded automatically from a .env
file (TALKDISK_ENV_FILE, else .env next to this file, else .env in the current
folder). Existing environment variables are never overwritten. The host name
is turned into a key: upper-case, every non-alphanumeric character -> "_".

    host "sqlprod01.corp.local"  ->  key SQLPROD01_CORP_LOCAL

    SQL_SQLPROD01_CORP_LOCAL_USER=report_reader      (required)
    SQL_SQLPROD01_CORP_LOCAL_PASSWORD=...            (required)
    SQL_SQLPROD01_CORP_LOCAL_DATABASE=Reporting      (optional default database)
    SQL_SQLPROD01_CORP_LOCAL_PORT=1433               (optional)
    SQL_SQLPROD01_CORP_LOCAL_DRIVER=ODBC Driver 18 for SQL Server   (optional, auto-detected)
    SQL_SQLPROD01_CORP_LOCAL_TRUST_CERT=yes          (optional, self-signed server cert)
    SQL_SQLPROD01_CORP_LOCAL_SERVER=10.1.2.3         (optional: the key is an alias,
                                                      connect to this server instead)

Only hosts that have USER and PASSWORD configured can be queried, so the .env
file is also the allowlist of reachable servers.

Guard rails (layered; the database login's permissions are the real boundary):
  1. Static check: exactly one statement, starting with SELECT or WITH; comments,
     string literals and quoted identifiers are stripped first, then any write /
     DDL / exec / session keyword anywhere rejects the query (INSERT, UPDATE,
     DELETE, MERGE, SELECT ... INTO, CREATE, ALTER, DROP, TRUNCATE, EXEC, GRANT,
     OPENROWSET, NEXT VALUE FOR, xp_/sp_ procedures, ...).
  2. Runtime: ApplicationIntent=ReadOnly, autocommit off, and the transaction is
     always rolled back, so anything that slipped through is undone.
  3. Limits: max rows, max result size, query timeout, login timeout.
  4. Deployment: use a login that only has db_datareader (see README).
"""

import argparse
import base64
import datetime as _dt
import decimal
import json
import os
import re
import sys
import time
import uuid

DEFAULT_MAX_ROWS = 10_000
DEFAULT_MAX_BYTES = 900_000  # keeps results under the agent's 1M char output cap
DEFAULT_TIMEOUT = 120
LOGIN_TIMEOUT = 15
PREFERRED_DRIVERS = ("ODBC Driver 18 for SQL Server", "ODBC Driver 17 for SQL Server",
                     "ODBC Driver 13 for SQL Server", "SQL Server Native Client 11.0", "SQL Server")


class QueryNotAllowed(ValueError):
    """The query failed the read-only guard rail."""


class SqlConfigError(RuntimeError):
    """Missing or invalid connection settings for a host."""


# --------------------------------------------------------------------- .env

def load_env_file(path=None, override=False):
    """Minimal .env loader (KEY=VALUE, optional quotes, # comments, `export`).

    Returns the path loaded, or None. Uses python-dotenv semantics for the
    common cases without needing the package.
    """
    candidates = [path] if path else [
        os.environ.get("TALKDISK_ENV_FILE"),
        os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env"),  # <project>/.env
        os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"),
        os.path.join(os.getcwd(), ".env"),
    ]
    for cand in candidates:
        if cand and os.path.isfile(cand):
            with open(cand, "r", encoding="utf-8-sig") as fh:
                for raw in fh:
                    line = raw.strip()
                    if not line or line.startswith("#"):
                        continue
                    if line.startswith("export "):
                        line = line[7:].lstrip()
                    key, sep, value = line.partition("=")
                    key = key.strip()
                    if not sep or not key:
                        continue
                    value = value.strip()
                    quote = value[:1]
                    if len(value) >= 2 and quote in "\"'" and value.endswith(quote):
                        value = value[1:-1]
                        if quote == '"':
                            value = value.replace("\\n", "\n").replace('\\"', '"')
                    else:
                        value = re.split(r"\s+#", value, maxsplit=1)[0].rstrip()
                    if override or key not in os.environ:
                        os.environ[key] = value
            return cand
    return None


_ENV_LOADED = False


def _ensure_env():
    global _ENV_LOADED
    if not _ENV_LOADED:
        load_env_file()
        _ENV_LOADED = True


# --------------------------------------------------------------- guard rail

# Statement keywords that change data, schema, permissions, server state or
# session state, or run arbitrary code. Matched as whole words after literals,
# comments and quoted identifiers are removed. T-SQL does not require ';'
# between statements ("SELECT 1 DELETE FROM t" is two statements), so every
# dangerous statement keyword must be blocked, not just ';'.
BLOCKED_WORDS = {
    # DML
    "INSERT", "UPDATE", "DELETE", "MERGE", "INTO", "WRITETEXT", "UPDATETEXT", "BULK",
    # DDL
    "CREATE", "ALTER", "DROP", "TRUNCATE", "RENAME",
    # DCL / security
    "GRANT", "REVOKE", "DENY",
    # procedural / code execution / remote
    "EXEC", "EXECUTE", "SP_EXECUTESQL", "OPENROWSET", "OPENQUERY", "OPENDATASOURCE",
    "OPENXML", "DECLARE", "SET", "USE", "GO", "WAITFOR",
    # transactions
    "BEGIN", "COMMIT", "ROLLBACK", "SAVE", "TRAN", "TRANSACTION",
    # server admin
    "DBCC", "BACKUP", "RESTORE", "SHUTDOWN", "KILL", "RECONFIGURE", "CHECKPOINT",
    "ENABLE", "DISABLE",  # ENABLE/DISABLE TRIGGER
    "RECEIVE", "SEND",    # Service Broker: RECEIVE dequeues (a write)
}
# Not blocked on purpose (common column names, harmless without DECLARE):
# OPEN, CLOSE, FETCH (needed for OFFSET ... FETCH NEXT), RETURN, GOTO.
# Procedure-name prefixes: extended / system stored procedures.
BLOCKED_PREFIXES = ("XP_", "SP_")
_WORD = re.compile(r"[A-Za-z_@#][A-Za-z0-9_@#$]*")


def _mask(sql):
    """Replace comments with spaces and literals / quoted identifiers with tokens.

    Handles T-SQL nested /* */ comments, '' escapes in strings, ]] escapes in
    [identifiers], "" in "identifiers". Raises QueryNotAllowed if unterminated.
    """
    out, i, n = [], 0, len(sql)
    while i < n:
        c = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if c == "-" and nxt == "-":
            j = sql.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
        elif c == "/" and nxt == "*":
            depth, i = 1, i + 2
            while i < n and depth:
                if sql.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif sql.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            if depth:
                raise QueryNotAllowed("unterminated /* comment")
            out.append(" ")
        elif c in ("'", '"', "["):
            close = {"'": "'", '"': '"', "[": "]"}[c]
            i += 1
            while True:
                if i >= n:
                    raise QueryNotAllowed("unterminated %s literal/identifier" % c)
                if sql[i] == close:
                    if i + 1 < n and sql[i + 1] == close:
                        i += 2  # escaped quote
                        continue
                    i += 1
                    break
                i += 1
            out.append(" __LIT__ " if c == "'" else " __ID__ ")
        else:
            out.append(c)
            i += 1
    return "".join(out)


def validate_select(sql):
    """Raise QueryNotAllowed unless `sql` is a single read-only SELECT statement.

    Returns the query unchanged (minus trailing semicolons/whitespace) if allowed.
    False positives are possible (e.g. an unbracketed column named `open`):
    wrap such names in [brackets].
    """
    if not isinstance(sql, str) or not sql.strip():
        raise QueryNotAllowed("empty query")
    masked = _mask(sql)
    body = masked.strip()
    while body.endswith(";"):
        body = body[:-1].rstrip()
    if ";" in body:
        raise QueryNotAllowed("only one statement is allowed (found ';')")
    first = _WORD.search(body.lstrip("( \t\r\n"))
    if not first or first.group(0).upper() not in ("SELECT", "WITH"):
        raise QueryNotAllowed("query must start with SELECT or WITH")
    for m in _WORD.finditer(body):
        w = m.group(0).upper()
        if w in BLOCKED_WORDS:
            raise QueryNotAllowed("keyword %s is not allowed (read-only: SELECT only)" % w)
        if w.startswith(BLOCKED_PREFIXES):
            raise QueryNotAllowed("system/extended procedure %s is not allowed" % m.group(0))
    if re.search(r"\bNEXT\s+VALUE\s+FOR\b", body, re.I):
        raise QueryNotAllowed("NEXT VALUE FOR changes a sequence; not allowed")
    return re.sub(r"[\s;]+$", "", sql)


# --------------------------------------------------------------- connection

def host_key(host):
    return re.sub(r"[^A-Za-z0-9]", "_", host.strip()).upper()


def configured_hosts():
    _ensure_env()
    keys = set()
    for k in os.environ:
        m = re.match(r"^SQL_(.+)_USER$", k)
        if m and os.environ.get("SQL_%s_PASSWORD" % m.group(1)):
            keys.add(m.group(1))
    return sorted(keys)


def _host_settings(host):
    _ensure_env()
    key = host_key(host)

    def get(name, default=None):
        return os.environ.get("SQL_%s_%s" % (key, name), default)

    user, password = get("USER"), get("PASSWORD")
    if not user or not password:
        raise SqlConfigError(
            "no credentials for host %r: set SQL_%s_USER and SQL_%s_PASSWORD in the prod .env "
            "(configured hosts: %s)" % (host, key, key, ", ".join(configured_hosts()) or "none"))
    return {
        "server": get("SERVER", host),
        "port": get("PORT"),
        "user": user,
        "password": password,
        "database": get("DATABASE"),
        "driver": get("DRIVER"),
        "trust_cert": (get("TRUST_CERT", "no") or "no").lower() in ("1", "yes", "true"),
    }


def _pick_driver(pyodbc, wanted=None):
    if wanted:
        return wanted
    installed = set(pyodbc.drivers())
    for d in PREFERRED_DRIVERS:
        if d in installed:
            return d
    raise SqlConfigError("no SQL Server ODBC driver found (installed: %s)" % sorted(installed))


def _conn_str_value(v):
    v = str(v)
    return "{%s}" % v.replace("}", "}}") if re.search(r"[;{}=\s]", v) else v


def _connect(host, database):
    try:
        import pyodbc
    except ImportError as exc:
        raise SqlConfigError("pyodbc is not installed on this machine") from exc
    s = _host_settings(host)
    server = s["server"] + ("," + s["port"] if s["port"] else "")
    parts = {
        "DRIVER": "{%s}" % _pick_driver(pyodbc, s["driver"]),
        "SERVER": _conn_str_value(server),
        "UID": _conn_str_value(s["user"]),
        "PWD": _conn_str_value(s["password"]),
        "ApplicationIntent": "ReadOnly",
        "APP": "talkdisk-readonly",
        "Encrypt": "yes",
        "TrustServerCertificate": "yes" if s["trust_cert"] else "no",
    }
    db = database or s["database"]
    if db:
        parts["DATABASE"] = _conn_str_value(db)
    conn_str = ";".join("%s=%s" % kv for kv in parts.items())
    try:
        conn = pyodbc.connect(conn_str, autocommit=False, timeout=LOGIN_TIMEOUT)
    except pyodbc.Error as exc:
        # never echo the connection string (it holds the password)
        raise SqlConfigError("could not connect to %r: %s" % (host, exc.args[-1] if exc.args else exc)) from None
    return conn, db


def _jsonable(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, decimal.Decimal):
        return str(v)  # keep exact precision for money values
    if isinstance(v, (_dt.datetime, _dt.date, _dt.time)):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray, memoryview)):
        return "base64:" + base64.b64encode(bytes(v)).decode("ascii")
    if isinstance(v, uuid.UUID):
        return str(v)
    return str(v)


def run_select(host, query, database=None, params=None, max_rows=DEFAULT_MAX_ROWS,
               timeout=DEFAULT_TIMEOUT, max_bytes=DEFAULT_MAX_BYTES):
    """Run one read-only SELECT on `host` and return the data.

    Args:
        host: server name as configured in .env (see module docstring).
        query: a single SELECT / WITH ... SELECT statement. Use ? placeholders
            with `params` for values instead of string formatting.
        database: optional; defaults to SQL_<HOST>_DATABASE, else the login's default.
        params: optional list of values for ? placeholders.
        max_rows / max_bytes: stop fetching after this many rows / bytes of
            JSON (result marked truncated=True).
        timeout: query timeout in seconds.

    Returns: {"host", "database", "columns", "rows" (list of lists, JSON-safe),
              "row_count", "truncated", "elapsed_sec"}
    Raises: QueryNotAllowed, SqlConfigError, pyodbc.Error
    """
    sql = validate_select(query)
    t0 = time.time()
    conn, db = _connect(host, database)
    try:
        conn.timeout = int(timeout)
        cur = conn.cursor()
        if params:
            cur.execute(sql, *params)
        else:
            cur.execute(sql)
        if cur.description is None:
            raise QueryNotAllowed("statement returned no result set")
        columns = [d[0] for d in cur.description]
        rows, size, truncated = [], 2, False
        while True:
            batch = cur.fetchmany(min(500, max_rows - len(rows) + 1))
            if not batch:
                break
            for r in batch:
                if len(rows) >= max_rows:
                    truncated = True
                    break
                row = [_jsonable(v) for v in r]
                size += len(json.dumps(row, ensure_ascii=False)) + 1
                if size > max_bytes:
                    truncated = True
                    break
                rows.append(row)
            if truncated:
                break
        cur.close()
    finally:
        try:
            conn.rollback()  # read-only: never commit anything
        finally:
            conn.close()
    return {"host": host, "database": db, "columns": columns, "rows": rows,
            "row_count": len(rows), "truncated": truncated,
            "elapsed_sec": round(time.time() - t0, 3)}


# --------------------------------------------------------------------- CLI

def _print_table(res, out=sys.stdout):
    cols = res["columns"]
    data = [["" if v is None else str(v) for v in r] for r in res["rows"]]
    widths = [min(60, max([len(c)] + [len(r[i]) for r in data])) for i, c in enumerate(cols)]
    fmt = " | ".join("%%-%ds" % w for w in widths)
    out.write(fmt % tuple(cols) + "\n" + "-+-".join("-" * w for w in widths) + "\n")
    for r in data:
        out.write(fmt % tuple(v[:60] for v in r) + "\n")
    out.write("(%d rows%s)\n" % (res["row_count"], ", truncated" if res["truncated"] else ""))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("query", nargs="?")
    ap.add_argument("--host")
    ap.add_argument("--database")
    ap.add_argument("--max-rows", type=int, default=DEFAULT_MAX_ROWS)
    ap.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT)
    ap.add_argument("--format", choices=["json", "table"], default="json")
    ap.add_argument("--check", metavar="QUERY", help="only validate the query, do not connect")
    ap.add_argument("--list-hosts", action="store_true")
    ap.add_argument("--job", help="(used by prod_agent) JSON file with host/database/query/params")
    a = ap.parse_args()

    try:
        if a.check is not None:
            validate_select(a.check)
            print("allowed")
            return 0
        if a.list_hosts:
            print("\n".join(configured_hosts()) or "(none)")
            return 0
        if a.job:
            with open(a.job, "r", encoding="utf-8") as fh:
                job = json.load(fh)
            res = run_select(job["host"], job["query"], job.get("database"), job.get("params"),
                             int(job.get("max_rows") or DEFAULT_MAX_ROWS),
                             int(job.get("timeout") or DEFAULT_TIMEOUT))
            print(json.dumps(res, ensure_ascii=False))
            return 0
        if not a.host or not a.query:
            ap.error("--host and a query are required")
        res = run_select(a.host, a.query, a.database, None, a.max_rows, a.timeout)
    except QueryNotAllowed as exc:
        sys.stderr.write("REJECTED: %s\n" % exc)
        return 3
    except SqlConfigError as exc:
        sys.stderr.write("CONFIG: %s\n" % exc)
        return 4
    if a.format == "table":
        _print_table(res)
    else:
        print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
