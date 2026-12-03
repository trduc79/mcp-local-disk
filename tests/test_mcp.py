import json
import os
import subprocess
import sys

import pytest

from conftest import REPO


class Server:
    def __init__(self):
        self.p = subprocess.Popen([sys.executable, os.path.join(REPO, "mcp_server.py")], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, text=True, env=dict(os.environ))
        self.n = 0
        self.call("initialize", {"protocolVersion": "2025-06-18"})

    def call(self, method, params=None):
        self.n += 1
        self.p.stdin.write(json.dumps({"jsonrpc": "2.0", "id": self.n, "method": method,
                                       "params": params or {}}) + "\n")
        self.p.stdin.flush()
        return json.loads(self.p.stdout.readline())["result"]

    def tool(self, tool_name, **args):
        r = self.call("tools/call", {"name": tool_name, "arguments": args})
        text = r["content"][0]["text"]
        try:
            return r["isError"], json.loads(text)
        except ValueError:
            return r["isError"], text

    def close(self):
        self.p.stdin.close()
        self.p.wait(5)


@pytest.fixture
def server(env):
    s = Server()
    yield s
    s.close()


def test_tool_list(server):
    names = [t["name"] for t in server.call("tools/list")["tools"]]
    assert names[:5] == ["prod_sql", "prod_file", "prod_blob", "prod_delta", "prod_powershell"]
    assert "prod_run" not in names and "prod_schedule_add" in names


def test_tools_through_agent(env, agent, server):
    (env.files / "in.csv").write_text("1")
    (env.container / "a.txt").write_text("hello\n")
    agent()
    err, r = server.tool("prod_file", action="list", path=str(env.files), wait=30)
    assert not err and r["status"] == "ok" and r["data"]["items"][0]["name"] == "in.csv"
    err, r = server.tool("prod_blob", action="head", account="acct1", container="raw", name="a.txt", wait=30)
    assert not err and r["data"]["lines"] == ["hello"]
    err, r = server.tool("prod_sql", host="h", query="DELETE FROM t")
    assert err and "SELECT" in r
    err, r = server.tool("prod_blob", action="explode", account="acct1", container="raw")
    assert err and "unknown action" in r


def test_powershell_returns_awaiting_approval(env, agent, server):
    agent()
    err, r = server.tool("prod_powershell", script="Get-Service", wait=30)
    assert not err and r["state"] == "awaiting_approval" and "prod_agent.py approve" in r["hint"]


def test_schedule_tools(env, server):
    err, r = server.tool("prod_schedule_add", cron="0 9 * * MON-FRI", op="file.exists",
                         args={"path": str(env.files)}, days=3)
    assert not err and r["id"]
    err, lst = server.tool("prod_schedule_list")
    assert lst[0]["cron"] == "0 9 * * MON-FRI" and lst[0]["op"] == "file.exists"
    err, r = server.tool("prod_schedule_add", cron="61 * * * *", op="file.exists", args={"path": "x"})
    assert err and "out of range" in r
    sid = lst[0]["id"]
    err, r = server.tool("prod_schedule_disable", id=sid, duration="12h", reason="deploy")
    assert not err and r["disabled_until"] != "until enabled"
    err, lst = server.tool("prod_schedule_list")
    assert lst[0]["disabled"] and lst[0]["disabled_reason"] == "deploy"
    err, r = server.tool("prod_schedule_disable", id=sid, duration="soon")
    assert err and "bad duration" in r
    err, r = server.tool("prod_schedule_enable", id=sid)
    assert not err and r["was_disabled"] is True
    err, lst = server.tool("prod_schedule_list")
    assert "disabled" not in lst[0]
    err, r = server.tool("prod_schedule_remove", id=sid)
    assert r["removed"] is True


def test_blob_via_mcp_url_and_fields(env, agent, server):
    (env.container / "a.txt").write_text("hello\n")
    agent()
    err, r = server.tool("prod_blob", action="head", url="https://acct1.blob.core.windows.net/raw/a.txt", wait=30)
    assert not err and r["data"]["lines"] == ["hello"]
    err, r = server.tool("prod_blob", action="head", account="acct1", container="raw", name="a.txt", wait=30)
    assert not err and r["data"]["lines"] == ["hello"]
    err, r = server.tool("prod_blob", action="head", container="raw", name="a.txt", wait=30)  # default account
    assert not err and r["data"]["lines"] == ["hello"]
