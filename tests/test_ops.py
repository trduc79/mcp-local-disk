import os
import threading
import time

import pytest

import talkdisk_ops as ops
from conftest import az_calls


def run(op, **args):
    return ops.execute(op, args)


# ------------------------------------------------------------------ catalog

def test_unknown_op_and_unknown_args_rejected(env):
    code, p = run("cmd.run", script="dir")
    assert code == ops.EXIT_REJECTED and "unknown operation" in p["message"]
    code, p = run("file.exists", path=str(env.files), extra=1)
    assert code == ops.EXIT_REJECTED and "unknown argument" in p["message"]


def test_sql_select_validated_in_catalog(env):
    code, p = run("sql.select", host="h", query="DROP TABLE t")
    assert code == ops.EXIT_REJECTED and "SELECT" in p["message"]


# -------------------------------------------------------------------- files

def test_file_list_and_exists(env):
    (env.files / "a.csv").write_text("x" * 10)
    (env.files / "b.txt").write_text("y")
    (env.files / "sub").mkdir()
    (env.files / "sub" / "c.csv").write_text("zz")
    code, p = run("file.list", path=str(env.files), pattern="*.csv")
    assert code == 0 and [i["name"] for i in p["items"]] == ["a.csv"]
    assert p["items"][0]["size"] == 10 and p["items"][0]["modified"].endswith("+00:00")
    code, p = run("file.list", path=str(env.files), pattern="*.csv", recursive=True)
    assert sorted(i["name"] for i in p["items"]) == ["a.csv", "c.csv"]
    code, p = run("file.list", path=str(env.files), max_items=1)
    assert p["truncated"] and p["count"] == 1
    code, p = run("file.exists", path=str(env.files / "*.csv"))
    assert p["exists"] and p["match_count"] == 1
    code, p = run("file.exists", path=str(env.files / "nope.csv"))
    assert code == 0 and not p["exists"]


@pytest.mark.parametrize("bad", ["/etc/passwd", "{root}/../escape", "{root}/sub/../../x/*", "{root}/*/../../*"])
def test_file_paths_outside_roots_rejected(env, bad):
    code, p = run("file.exists", path=bad.format(root=env.files))
    assert code == ops.EXIT_REJECTED, p


def test_file_symlink_escape_rejected(env, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    os.symlink(outside, env.files / "link")
    code, p = run("file.list", path=str(env.files / "link"))
    assert code == ops.EXIT_REJECTED


def test_file_ops_need_configured_roots(env, monkeypatch):
    monkeypatch.delenv("TALKDISK_FILE_ROOTS")
    code, p = run("file.exists", path=str(env.files))
    assert code == ops.EXIT_CONFIG and "TALKDISK_FILE_ROOTS" in p["message"]


def test_file_wait_found_and_stable(env):
    target = env.files / "late.csv"

    def writer():
        time.sleep(1.0)
        target.write_text("part")
        time.sleep(1.0)
        target.write_text("partial-and-complete")
    threading.Thread(target=writer).start()
    code, p = run("file.wait", path=str(env.files / "*.csv"), timeout_sec=10, poll_sec=1,
                  min_size=10, stable_sec=1.5)
    assert code == 0 and p["found"] and p["stable"] and p["matches"][0]["size"] == 20


def test_file_wait_timeout_is_not_met(env):
    code, p = run("file.wait", path=str(env.files / "never.flag"), timeout_sec=1, poll_sec=1)
    assert code == ops.EXIT_NOT_MET and p["found"] is False


# -------------------------------------------------------------------- blobs

def test_blob_list_show_exists(env):
    (env.container / "2026").mkdir()
    (env.container / "2026" / "a.csv").write_text("h1,h2\n1,2\n")
    (env.container / "other.txt").write_text("x")
    code, p = run("blob.list", account="acct1", container="raw", prefix="2026/")
    assert code == 0 and [i["name"] for i in p["items"]] == ["2026/a.csv"]
    item = p["items"][0]
    assert item["size"] == 10 and item["lease"]["state"] == "available" and item["tier"] == "Hot"
    code, p = run("blob.show", account="acct1", container="raw", name="2026/a.csv")
    assert code == 0 and p["last_modified"] and p["lease"]["status"] == "unlocked"
    assert run("blob.exists", account="acct1", container="raw", name="other.txt")[1]["exists"] is True
    assert run("blob.exists", account="acct1", container="raw", name="nope")[1]["exists"] is False
    assert all(c[c.index("--auth-mode") + 1] == "login" for c in az_calls(env))


def test_blob_show_missing_is_runtime_error(env):
    code, p = run("blob.show", account="acct1", container="raw", name="missing.csv")
    assert code == ops.EXIT_RUNTIME and "BlobNotFound" in p["message"]


def test_blob_account_allowlist_and_names(env):
    assert run("blob.list", account="evilacct", container="raw")[0] == ops.EXIT_REJECTED
    assert run("blob.list", account="acct1", container="Bad_Name")[0] == ops.EXIT_REJECTED
    for name in ['a&calc', 'a|b&c', 'x"y', "a\nb", "/abs", "a%PATH%", "a^b", "a>b", "a`b"]:
        assert run("blob.show", account="acct1", container="raw", name=name)[0] == ops.EXIT_REJECTED, name
    assert az_calls(env) == []  # nothing reached az


PIPE_NAME = "dir/format=csv/partition_timestamp=2026-11-01T00:00:00/MSPAY USDT_UAB|2026-11.csv"


def test_blob_name_with_pipe_is_allowed(env):
    f = env.container / PIPE_NAME
    f.parent.mkdir(parents=True)
    f.write_text("h1,h2\n1,2\n3,4\n5,6\n7,8\n")
    code, p = run("blob.show", account="acct1", container="raw", name=PIPE_NAME)
    assert code == 0 and p["size"] == f.stat().st_size
    code, p = run("blob.head", account="acct1", container="raw", name=PIPE_NAME, lines=3)
    assert code == 0 and p["lines"] == ["h1,h2", "1,2", "3,4"]
    code, p = run("blob.list", account="acct1", container="raw", prefix=PIPE_NAME.split("|")[0])
    assert code == 0 and [b["name"] for b in p["items"]] == [PIPE_NAME]


def test_windows_cmdline_always_quotes_pipe(env):
    line = ops._win_cmdline(["C:\\az.cmd", "--name", "a|b.csv", "--n2", "x y|z", "--n3", "plain", "--p", "d\\|e\\"])
    assert '"a|b.csv"' in line and '"x y|z"' in line and "plain" in line and '"plain"' not in line
    assert line.count('"') == 6  # a|b.csv, "x y|z", and "d\\|e\\\\" are the only quoted arguments
    assert line.endswith('"d\\|e\\\\"')  # trailing backslashes doubled so they cannot escape the quote
    assert ops._win_cmdline(["az", "--name", "plain name"]) == 'az --name "plain name"'


def test_blob_not_logged_in_is_config_error(env, monkeypatch):
    monkeypatch.setenv("FAKE_AZ_NOT_LOGGED_IN", "1")
    code, p = run("blob.list", account="acct1", container="raw")
    assert code == ops.EXIT_CONFIG and "az login" in p["message"]


def test_blob_wait(env):
    def later():
        time.sleep(1.0)
        (env.container / "flag.done").write_text("ok")
    threading.Thread(target=later).start()
    code, p = run("blob.wait", account="acct1", container="raw", name="flag.done", timeout_sec=10, poll_sec=1)
    assert code == 0 and p["found"] and p["size"] == 2
    code, p = run("blob.wait", account="acct1", container="raw", name="never", timeout_sec=1, poll_sec=1)
    assert code == ops.EXIT_NOT_MET


def test_blob_break_lease(env):
    (env.container / "locked.csv").write_text("x")
    lease_dir = env.blobs / ".lease" / "acct1" / "raw"
    lease_dir.mkdir(parents=True)
    (lease_dir / "locked.csv.json").write_text('{"status": "locked", "state": "leased", "duration": "infinite"}')
    code, p = run("blob.break_lease", account="acct1", container="raw", name="locked.csv")
    assert code == 0 and p["lease_before"]["state"] == "leased" and p["lease_after"]["state"] == "broken"


def test_blob_head_and_read(env):
    lines = ["col_a,col_b"] + ["%d,%d" % (i, i * 2) for i in range(500)]
    (env.container / "big.csv").write_text("\n".join(lines) + "\n")
    code, p = run("blob.head", account="acct1", container="raw", name="big.csv", lines=5)
    assert code == 0 and p["lines"] == lines[:5]
    code, p = run("blob.head", account="acct1", container="raw", name="big.csv", lines=200)
    assert code == ops.EXIT_REJECTED  # max 100 lines
    code, p = run("blob.head", account="acct1", container="raw", name="big.csv")
    assert p["lines_returned"] == 100
    code, p = run("blob.read", account="acct1", container="raw", name="big.csv", max_bytes=50)
    assert code == 0 and p["truncated"] and p["bytes_returned"] == 50
    code, p = run("blob.read", account="acct1", container="raw", name="big.csv")
    assert not p["truncated"] and p["text"].splitlines() == lines
    (env.container / "bin.dat").write_bytes(b"PAR1\x00\x01\x02")
    assert run("blob.head", account="acct1", container="raw", name="bin.dat")[0] == ops.EXIT_REJECTED


def test_blob_parquet(env):
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq
    import decimal
    tbl = pa.table({"id": list(range(50)), "name": ["n%d" % i for i in range(50)],
                    "amt": pa.array([decimal.Decimal("1.25")] * 50, pa.decimal128(10, 2))})
    pq.write_table(tbl, str(env.container / "t.parquet"), row_group_size=20)
    code, p = run("blob.parquet", account="acct1", container="raw", name="t.parquet", rows=3)
    assert code == 0 and p["num_rows"] == 50 and p["num_row_groups"] == 3
    assert [s["name"] for s in p["schema"]] == ["id", "name", "amt"]
    assert p["rows"] == [[0, "n0", "1.25"], [1, "n1", "1.25"], [2, "n2", "1.25"]]
    code, p = run("blob.parquet", account="acct1", container="raw", name="t.parquet", rows=2, columns=["name"])
    assert p["columns"] == ["name"] and p["rows"] == [["n0"], ["n1"]]
    code, p = run("blob.parquet", account="acct1", container="raw", name="t.parquet", columns=["nope"])
    assert code == ops.EXIT_REJECTED


def _make_delta(env):
    dl = pytest.importorskip("deltalake")
    pa = pytest.importorskip("pyarrow")
    path = env.container / "tables" / "txs"
    dl.write_deltalake(str(path), pa.table({"id": [1, 2], "region": ["eu", "us"]}), partition_by=["region"])
    dl.write_deltalake(str(path), pa.table({"id": [3], "region": ["eu"]}), mode="append")
    return path


def test_delta_info(env):
    _make_delta(env)
    code, p = run("delta.info", account="acct1", container="raw", path="tables/txs", history=5)
    assert code == 0, p
    assert p["version"] == 1 and p["partition_columns"] == ["region"]
    assert [f["name"] for f in p["schema"]] == ["id", "region"]
    assert [h["version"] for h in p["history"]] == [1, 0]
    assert p["history"][0]["operation"] == "WRITE"


def test_delta_info_missing_table(env):
    code, p = run("delta.info", account="acct1", container="raw", path="tables/none")
    assert code == ops.EXIT_RUNTIME and "no Delta log" in p["message"]


def test_delta_head(env, monkeypatch):
    path = _make_delta(env)
    import deltalake
    real = deltalake.DeltaTable
    seen = {}

    def local_table(uri, version=None, storage_options=None):
        seen.update(uri=uri, opts=storage_options)
        return real(str(path), version=version)
    monkeypatch.setattr(deltalake, "DeltaTable", local_table)
    code, p = run("delta.head", account="acct1", container="raw", path="tables/txs", rows=10)
    assert code == 0, p
    assert seen["uri"] == "abfss://raw@acct1.dfs.core.windows.net/tables/txs"
    assert seen["opts"] == {"use_azure_cli": "true"}
    assert sorted(r[p["columns"].index("id")] for r in p["rows"]) == [1, 2, 3] and p["version"] == 1


# ---------------------------------------------------------------- powershell

def test_powershell_runs_and_reports_failure(env):
    code, p = run("powershell.run", script="Write-Output 'hello'")
    assert code == 0 and "FAKE-PWSH ran" in p["stdout"] and "hello" in p["stdout"]
    code, p = run("powershell.run", script="Write-Error x\nexit 7")
    assert code == ops.EXIT_RUNTIME and p["exit_code"] == 7
    assert ops.needs_approval("powershell.run") and not ops.needs_approval("blob.show")


# ------------------------------------------------- url or account/container/name

URL = ("https://acct1.blob.core.windows.net/raw/dir/format=csv/partition_timestamp=2026-11-01T00:00:00/"
       "MSPAY%20USDT_UAB%7C2026-11.csv")


def test_blob_url_gives_account_container_and_name(env):
    f = env.container / PIPE_NAME
    f.parent.mkdir(parents=True)
    f.write_text("h1,h2\n1,2\n3,4\n5,6\n")
    assert ops.validate_job("blob.head", {"url": URL, "lines": 3}) == {
        "account": "acct1", "container": "raw", "name": PIPE_NAME, "lines": 3, "max_bytes": 262_144}
    code, p = run("blob.head", url=URL, lines=3)
    assert code == 0 and p["lines"] == ["h1,h2", "1,2", "3,4"]
    code, p = run("blob.show", url=URL)
    assert code == 0 and p["size"] == f.stat().st_size


def test_blob_explicit_fields_and_mixed_forms(env):
    (env.container / "a.txt").write_text("hello\n")
    assert run("blob.head", account="acct1", container="raw", name="a.txt")[1]["lines"] == ["hello"]
    # url for the location, explicit name only when consistent
    code, p = run("blob.head", url="https://acct1.blob.core.windows.net/raw", name="a.txt")
    assert code == 0 and p["lines"] == ["hello"]
    # url + same explicit values is fine; a different value is a conflict
    assert run("blob.exists", url="https://acct1.blob.core.windows.net/raw/a.txt", account="acct1", name="a.txt")[0] == 0
    code, p = run("blob.exists", url="https://acct1.blob.core.windows.net/raw/a.txt", name="b.txt")
    assert code == ops.EXIT_REJECTED and "conflicts" in p["message"]
    # list: the url's blob part is the prefix; delta: it is the path
    code, p = run("blob.list", url="https://acct1.blob.core.windows.net/raw/a.")
    assert code == 0 and [b["name"] for b in p["items"]] == ["a.txt"]
    assert ops.validate_job("delta.info", {"url": "https://acct1.blob.core.windows.net/raw/tbl/x"})["path"] == "tbl/x"


def test_blob_url_cannot_bypass_guard_rails(env):
    for bad in ("https://acct1.blob.core.windows.net/raw/a.txt?sv=2022&sig=SECRET",
                "https://acct1.blob.core.windows.net/raw/a.txt#frag",
                "http://acct1.blob.core.windows.net/raw/a.txt",
                "https://acct1.blob.core.windows.net.evil.com/raw/a.txt",
                "https://evil.example.com/raw/a.txt",
                "https://user:pw@acct1.blob.core.windows.net/raw/a.txt",
                "https://acct1.blob.core.windows.net/raw/a%26calc.txt",      # decodes to a forbidden char
                "https://acct1.blob.core.windows.net/raw/a%0Ab.txt"):
        assert run("blob.show", url=bad)[0] == ops.EXIT_REJECTED, bad
    # an account that is not allowlisted on prod is still refused when it comes from a url
    code, p = run("blob.show", url="https://otheracct.blob.core.windows.net/raw/a.txt")
    assert code == ops.EXIT_REJECTED and "TALKDISK_BLOB_ACCOUNTS" in p["message"]
    assert run("sql.select", host="h", query="select 1", url=URL)[0] == ops.EXIT_REJECTED  # url only for blob/delta
    assert az_calls(env) == []


def test_blob_parquet_stats_reads_only_the_footer(env):
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq
    import random
    rnd = random.Random(1)
    n = 40000                                       # bigger than the 64 KB tail, so the footer is a partial read
    tbl = pa.table({"id": list(range(n)), "name": ["x" * 60 + str(rnd.random()) for _ in range(n)],
                    "opt": pa.array([None if i % 4 == 0 else float(i) for i in range(n)], pa.float64())})
    path = env.container / "big.parquet"
    pq.write_table(tbl, str(path), row_group_size=10000, compression="none")
    size = path.stat().st_size
    assert size > ops._STAT_TAIL
    code, p = run("blob.parquet_stats", account="acct1", container="raw", name="big.parquet")
    assert code == 0 and p["num_rows"] == n and p["num_row_groups"] == 4 and p["size"] == size
    c = {x["name"]: x for x in p["columns"]}
    assert (c["id"]["min"], c["id"]["max"], c["id"]["null_count"]) == (0, n - 1, 0)
    assert c["opt"]["null_count"] == n // 4 and c["opt"]["min"] == 1.0
    assert len(c["name"]["min"]) <= ops._STAT_TEXT + 3                              # long strings are cut
    code, p = run("blob.parquet_stats", account="acct1", container="raw", name="big.parquet", columns=["id"])
    assert [x["name"] for x in p["columns"]] == ["id"]
    assert run("blob.parquet_stats", account="acct1", container="raw", name="big.parquet",
               columns=["nope"])[0] == ops.EXIT_REJECTED
    (env.container / "t.txt").write_text("not parquet at all, just text\n")
    assert run("blob.parquet_stats", account="acct1", container="raw", name="t.txt")[0] == ops.EXIT_REJECTED
    # only the tail was requested from az, never the whole blob
    ranges = [c for c in az_calls(env) if "download" in c and "--start-range" in c]
    assert ranges and all(int(c[c.index("--start-range") + 1]) > 0 for c in ranges[:1])


def test_blob_default_account_fallback(env, monkeypatch):
    (env.container / "a.txt").write_text("hello\n")
    # exactly one allowlisted account: it is the default when neither url nor account is given
    assert run("blob.head", container="raw", name="a.txt")[1]["lines"] == ["hello"]
    # several allowlisted accounts and no default: say what is missing
    monkeypatch.setenv("TALKDISK_BLOB_ACCOUNTS", "acct1,acct2")
    code, p = run("blob.head", container="raw", name="a.txt")
    assert code == ops.EXIT_REJECTED and "TALKDISK_BLOB_DEFAULT_ACCOUNT" in p["message"]
    assert p["missing"] == ["account"] and p["ask_user"] and "MISSING INFO" in p["message"]
    monkeypatch.setenv("TALKDISK_BLOB_DEFAULT_ACCOUNT", "acct1")
    assert run("blob.head", container="raw", name="a.txt")[1]["lines"] == ["hello"]
    monkeypatch.setenv("TALKDISK_BLOB_DEFAULT_ACCOUNT", "evilacct")                # default must be allowlisted
    assert run("blob.head", container="raw", name="a.txt")[0] == ops.EXIT_REJECTED
    monkeypatch.delenv("TALKDISK_BLOB_DEFAULT_ACCOUNT")
    assert run("blob.head", account="acct2", container="raw", name="a.txt")[0] != ops.EXIT_REJECTED  # explicit still wins
    code, p = run("blob.head", account="acct1", name="a.txt")
    assert code == ops.EXIT_REJECTED and "TALKDISK_BLOB_DEFAULT_CONTAINER" in p["message"]
    assert p["missing"] == ["container"] and p["ask_user"]
    src = {}
    monkeypatch.setenv("TALKDISK_BLOB_DEFAULT_CONTAINER", "raw")
    ops.validate_job("blob.head", {"account": "acct1", "name": "a.txt"}, sources=src)
    assert src == {"container": "TALKDISK_BLOB_DEFAULT_CONTAINER"}
    monkeypatch.delenv("TALKDISK_BLOB_DEFAULT_CONTAINER")
    monkeypatch.setenv("TALKDISK_BLOB_DEFAULT_CONTAINER", "raw")                   # default container
    assert run("blob.head", account="acct1", name="a.txt")[1]["lines"] == ["hello"]
    monkeypatch.setenv("TALKDISK_BLOB_DEFAULT_CONTAINER", "Bad_Name")              # must be a valid name
    assert run("blob.head", account="acct1", name="a.txt")[0] == ops.EXIT_REJECTED


def test_dev_validation_leaves_account_default_to_prod(env, monkeypatch):
    monkeypatch.delenv("TALKDISK_BLOB_ACCOUNTS")
    out = ops.validate_job("blob.head", {"container": "raw", "name": "a.txt"}, prod_config=False)
    assert out["account"] is None and out["name"] == "a.txt"
    out = ops.validate_job("blob.head", {"url": URL}, prod_config=False)
    assert out["account"] == "acct1" and "url" not in out

