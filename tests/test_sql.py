import decimal
import datetime
import sys
import types

import pytest

import talkdisk_sql as ts
from talkdisk_sql import QueryNotAllowed, validate_select

ALLOWED = [
    "SELECT 1",
    "select top 10 * from dbo.Txs where status = 'DELETE' order by id desc;",
    "WITH c AS (SELECT id FROM t) SELECT * FROM c",
    "SELECT [update], [insert into] FROM t",
    'SELECT "drop" FROM t',
    "SELECT a -- DROP TABLE x\nFROM t",
    "SELECT a /* outer /* nested DELETE */ still comment */ FROM t",
    "SELECT o.[Open], o.[Close], Open_Price FROM px o",
    "SELECT Open, Close FROM prices",
    "SELECT * FROM t ORDER BY id OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY",
    "(SELECT 1) UNION ALL (SELECT 2)",
    "SELECT 'it''s; fine' AS x",
    "SELECT N'xp_cmdshell' AS s",
    "SELECT * FROM t WHERE id = ?",
    "SELECT COUNT(*) FROM sys.tables;;  ",
]

BLOCKED = [
    "", "   -- only a comment\n", "DELETE FROM t", "UPDATE t SET a=1", "INSERT INTO t VALUES (1)",
    "SELECT * INTO newt FROM t", "SELECT 1; DROP TABLE t", "SELECT 1 DROP TABLE t",
    "SELECT 1\nGO\nDELETE FROM t", "WITH c AS (SELECT 1 a) DELETE FROM c",
    "WITH c AS (SELECT * FROM t) UPDATE c SET a = 1",
    "MERGE t USING s ON 1=1 WHEN MATCHED THEN DELETE;", "TRUNCATE TABLE t", "CREATE TABLE x(a int)",
    "ALTER TABLE t ADD b int", "EXEC sp_who", "EXECUTE('DROP TABLE t')", "SELECT 1 EXEC xp_cmdshell 'dir'",
    "SELECT * FROM OPENROWSET('SQLNCLI','x','DELETE FROM t')", "SELECT * FROM OPENQUERY(lnk,'select 1')",
    "SELECT NEXT VALUE FOR dbo.seq", "SELECT 1 WAITFOR DELAY '00:01'", "DECLARE @a int SELECT 1",
    "SELECT 1 /* unterminated", "SELECT 'unterminated", "SELECT [x FROM t", "USE master SELECT 1",
    "GRANT SELECT ON t TO u", "BEGIN TRAN SELECT 1", "SELECT 1 SHUTDOWN", "select 1;delete t",
    "DBCC CHECKDB", "SELECT dbo.xp_foo()", "SELECT 1 ENABLE TRIGGER trg ON t", "RECEIVE * FROM q",
    "SET NOCOUNT ON SELECT 1", "SELECT 1 KILL 55",
]


@pytest.mark.parametrize("q", ALLOWED)
def test_allowed(q):
    validate_select(q)


@pytest.mark.parametrize("q", BLOCKED)
def test_blocked(q):
    with pytest.raises(QueryNotAllowed):
        validate_select(q)


def test_trailing_semicolons_stripped():
    assert validate_select("SELECT 1 ;; \n") == "SELECT 1"


def test_env_file_parsing(tmp_path, monkeypatch):
    f = tmp_path / ".env"
    f.write_text('# c\nSQL_A_USER=u\nSQL_A_PASSWORD="p@ss;w=rd # kept"\n'
                 "export SQL_B_USER='bu'\nSQL_B_PASSWORD=secret   # dropped\nKEEP=x\n")
    monkeypatch.setenv("KEEP", "original")
    for k in ("SQL_A_USER", "SQL_A_PASSWORD", "SQL_B_USER", "SQL_B_PASSWORD"):
        monkeypatch.delenv(k, raising=False)
    assert ts.load_env_file(str(f)) == str(f)
    import os
    assert os.environ["SQL_A_PASSWORD"] == "p@ss;w=rd # kept"
    assert os.environ["SQL_B_USER"] == "bu"
    assert os.environ["SQL_B_PASSWORD"] == "secret"
    assert os.environ["KEEP"] == "original"  # never overrides existing env


class _FakePyodbc(types.ModuleType):
    class Error(Exception):
        pass

    def __init__(self):
        super().__init__("pyodbc")
        self.log = []

    def drivers(self):
        return ["SQL Server", "ODBC Driver 18 for SQL Server"]

    def connect(self, cs, autocommit=True, timeout=0):
        self.log.append(("connect", cs, autocommit))
        if "badhost" in cs:
            raise self.Error("08001", "[08001] Login failed.")
        log = self.log

        class Cur:
            description = None

            def execute(self, sql, *p):
                log.append(("execute", sql, p))
                self.description = [("id",), ("amount",), ("at",)]
                self.rows = [(i, decimal.Decimal("10.50"), datetime.datetime(2026, 12, 1, 8)) for i in range(25)]

            def fetchmany(self, n):
                b, self.rows = self.rows[:n], self.rows[n:]
                return b

            def close(self):
                pass

        class Conn:
            timeout = 0

            def cursor(self):
                return Cur()

            def rollback(self):
                log.append(("rollback",))

            def commit(self):
                log.append(("COMMIT",))

            def close(self):
                log.append(("close",))
        return Conn()


@pytest.fixture
def fake_pyodbc(monkeypatch):
    mod = _FakePyodbc()
    monkeypatch.setitem(sys.modules, "pyodbc", mod)
    monkeypatch.setattr(ts, "_ENV_LOADED", True)
    monkeypatch.setenv("SQL_SQLPROD01_CORP_LOCAL_USER", "reader")
    monkeypatch.setenv("SQL_SQLPROD01_CORP_LOCAL_PASSWORD", "p;w=d")
    monkeypatch.setenv("SQL_SQLPROD01_CORP_LOCAL_DATABASE", "Reporting")
    monkeypatch.setenv("SQL_REPORTING_USER", "u")
    monkeypatch.setenv("SQL_REPORTING_PASSWORD", "p")
    monkeypatch.setenv("SQL_REPORTING_SERVER", "10.1.2.3")
    monkeypatch.setenv("SQL_REPORTING_PORT", "14330")
    monkeypatch.setenv("SQL_BADHOST_USER", "x")
    monkeypatch.setenv("SQL_BADHOST_PASSWORD", "y")
    return mod


def test_run_select_readonly_and_limits(fake_pyodbc):
    r = ts.run_select("sqlprod01.corp.local", "SELECT id FROM t WHERE id > ?", params=[5], max_rows=10)
    assert r["database"] == "Reporting" and r["row_count"] == 10 and r["truncated"]
    assert r["rows"][0] == [0, "10.50", "2026-12-01T08:00:00"]
    kinds = [c[0] for c in fake_pyodbc.log]
    assert kinds == ["connect", "execute", "rollback", "close"]  # never commits
    cs = fake_pyodbc.log[0][1]
    assert fake_pyodbc.log[0][2] is False  # autocommit off
    assert "ApplicationIntent=ReadOnly" in cs and "PWD={p;w=d}" in cs and "DATABASE=Reporting" in cs


def test_alias_server_and_port(fake_pyodbc):
    r = ts.run_select("reporting", "SELECT 1", database="Other")
    assert "SERVER=10.1.2.3,14330" in fake_pyodbc.log[0][1] and r["database"] == "Other"


def test_byte_cap(fake_pyodbc):
    r = ts.run_select("reporting", "SELECT 1", max_bytes=200)
    assert r["truncated"] and 0 < r["row_count"] < 25


def test_unknown_host_and_login_error_do_not_leak(fake_pyodbc):
    with pytest.raises(ts.SqlConfigError, match="SQL_UNKNOWN_HOST_USER"):
        ts.run_select("unknown-host", "SELECT 1")
    with pytest.raises(ts.SqlConfigError) as ei:
        ts.run_select("badhost", "SELECT 1")
    assert "PWD" not in str(ei.value) and "y" not in str(ei.value).split("'badhost'")[1]


def test_rejected_before_connecting(fake_pyodbc):
    with pytest.raises(QueryNotAllowed):
        ts.run_select("reporting", "DELETE FROM t")
    assert fake_pyodbc.log == []
