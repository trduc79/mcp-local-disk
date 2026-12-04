"""Which prod agents run on the shared folder, and stopping the extra ones (registry, stop request, CLI, web)."""
import json
import os
import subprocess
import sys
import time

import pytest

import dev_client as dc
import prod_agent as pa
import talkdisk_common as tc
import talkdisk_web as tw
from test_agent import make_agent
from test_queue import ran, submit  # noqa: F401  (ran is a fixture)
from test_web import _token, get, post, serve  # noqa: F401  (serve is a fixture)


def wait_for(cond, seconds=15):
    deadline = time.time() + seconds
    while not cond() and time.time() < deadline:
        time.sleep(0.1)
    return cond()


def alive(env):
    return [a for a in tc.list_agents(env.root) if a["alive"]]


def test_agent_registers_each_tick_and_leaves_cleanly(env):
    a = make_agent(env)
    a.background_tick()
    (x,) = tc.list_agents(env.root)
    assert x["instance"] == a.instance and x["pid"] == os.getpid() and x["alive"] and x["status"] == "running"
    assert "instance=%s" % a.instance in tc.read_latest_heartbeat(env.root)[0]
    a.unregister()
    assert tc.list_agents(env.root) == []


def test_old_heartbeat_parsers_still_read_the_longer_line(env):
    make_agent(env).background_tick()
    ts, host, layout = dc._read_heartbeat(env.root)
    assert layout == tc.LAYOUT_VERSION and host
    assert tw.heartbeat(env.root)["layout_ok"]


def test_stale_entries_are_marked_then_forgotten(env):
    a = make_agent(env)
    a.background_tick()
    path = tc.agent_file(env.root, a.instance)
    info = tc.read_json(path)
    info["heartbeat"] = "2026-01-01T00:00:00+00:00"
    tc.write_json_atomic(path, info)
    assert tc.list_agents(env.root, forget_old=False)[0]["alive"] is False
    assert tc.list_agents(env.root) == [] and not os.path.exists(path)      # older than a day: removed


def test_graceful_stop_takes_no_new_job(env, ran):
    a = make_agent(env)
    a.background_tick()
    (jid,) = submit(env)
    tc.request_agent_stop(env.root, a.instance, "graceful", "me")
    a.background_tick()
    assert a.stop_mode == "graceful" and tc.list_agents(env.root)[0]["status"] == "stopping"
    a.process_inbox()
    assert ran == []                                         # the job stays queued for the agent that remains
    assert tc.chan_state(tc.jobs_dir(env.root), jid) == "queued"


def test_stopping_agent_does_not_answer_pings(env):
    a = make_agent(env)
    a.background_tick()
    tc.request_agent_stop(env.root, a.instance, "graceful", "me")
    a.background_tick()
    r = dc.ask_prod(env.root, "ping", timeout=0.5)
    assert r["ok"] is False                                  # its replacement answers, not the one leaving


def test_stop_now_stops_running_tasks(env):
    a = make_agent(env)
    a.background_tick()
    ctl = pa.RunControl()
    a._runs[7] = ctl
    tc.request_agent_stop(env.root, a.instance, "now", "me")
    a.background_tick()
    assert ctl.event.is_set() and a.stop_mode == "now" and "stopped by me" in ctl.reason


def test_stop_unknown_instance_is_refused(env):
    tc.ensure_layout(env.root)
    with pytest.raises(ValueError, match="unknown agent instance"):
        tc.request_agent_stop(env.root, "nope", "graceful", "me")
    with pytest.raises(ValueError, match="mode"):
        tc.request_agent_stop(env.root, "nope", "kill", "me")


def test_two_real_agents_listed_and_one_stopped(env, agent):
    agent()
    agent()
    assert wait_for(lambda: len(alive(env)) == 2)
    st = dc.agent_status(env.root)
    assert len(st["agents"]) == 2 and "duplicate_agents" in st
    keep, extra = sorted(alive(env), key=lambda a: a["started_at"])
    res = dc.stop_agent(env.root, extra["instance"], wait=10)
    assert res["exited"] is True
    assert [a["instance"] for a in alive(env)] == [keep["instance"]]
    assert "duplicate_agents" not in dc.agent_status(env.root)
    assert dc.ping(env.root)["pong"] is True                 # the remaining agent still serves pings


def test_cli_lists_agents_and_flags_duplicates(env, agent, capsys):
    agent()
    agent()
    assert wait_for(lambda: len(alive(env)) == 2)
    assert pa.main(["--root", env.root, "agents"]) == 0
    out = capsys.readouterr().out
    assert "2 agent(s)" in out and "MORE THAN ONE" in out
    inst = alive(env)[0]["instance"]
    assert pa.main(["--root", env.root, "stop-agent", inst, "--wait", "10"]) == 0
    assert wait_for(lambda: len(alive(env)) == 1)


def test_unregistered_local_process_found_and_killed(env):
    """An agent from code without the registry: only the OS process list shows it; `kill` ends it."""
    tc.ensure_layout(env.root)
    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", "prod_agent.py"])
    try:
        assert wait_for(lambda: p.pid in {x["pid"] for x in pa.local_agent_processes()})
        rep = pa.agents_report(env.root)
        assert p.pid in [x["pid"] for x in rep["unregistered_local_processes"]] and rep["fresh_agents"] >= 1
        with pytest.raises(SystemExit, match="not a prod_agent.py process"):
            pa.main(["--root", env.root, "kill", str(os.getpid()), "--yes"])      # anything else is refused
        assert pa.main(["--root", env.root, "kill", str(p.pid), "--yes"]) == 0
        assert p.wait(10) is not None
    finally:
        if p.poll() is None:
            p.kill()


def test_cli_words_are_not_mistaken_for_agents(monkeypatch):
    fake = [{"pid": 1, "ppid": 0, "cmdline": "python src/prod_agent.py agents"},
            {"pid": 2, "ppid": 0, "cmdline": "python src/prod_agent.py --root x"},
            {"pid": 3, "ppid": 2, "cmdline": "python src/prod_agent.py --root x"}]  # launcher stub + child
    monkeypatch.setattr(pa.subprocess, "run", lambda *a, **k: type("R", (), {"stdout": "\n".join(
        "%d %d %s" % (p["pid"], p["ppid"], p["cmdline"]) for p in fake)})())
    monkeypatch.setattr(pa.os, "name", "posix")
    assert [p["pid"] for p in pa.local_agent_processes()] == [3]


def test_web_agents_tab_and_guarded_stop(env, serve):
    a = make_agent(env)
    a.background_tick()
    dev, prod = serve("dev"), serve("prod")
    for base in (dev, prod):
        d = json.loads(get(base + "/api/agents")[1])
        assert d["alive"] == 1 and d["agents"][0]["instance"] == a.instance
        assert "cwd" not in d["agents"][0] and "python" not in d["agents"][0]
    assert post(prod + "/api/stop_agent", {"instance": a.instance})[0] == 501              # prod web stays read-only
    assert post(dev + "/api/stop_agent", {"instance": a.instance})[0] == 403               # no token
    assert not os.path.exists(tc.agent_stop_file(env.root, a.instance))
    tok = {"X-Talkdisk-Token": _token(dev)}
    assert post(dev + "/api/stop_agent", {"instance": "nope"}, tok)[0] == 400
    code, body = post(dev + "/api/stop_agent", {"instance": a.instance, "now": True}, tok)
    assert code == 200 and json.loads(body)["mode"] == "now"
    assert tc.read_json(tc.agent_stop_file(env.root, a.instance))["mode"] == "now"
    assert "stopAgent" in get(dev + "/")[1]


def test_heartbeat_is_throttled_to_every_20_seconds(env):
    a = make_agent(env)
    for _ in range(5):                       # five 1 s ticks inside the 20 s window: one heartbeat
        a.background_tick()
    assert len(tc.heartbeat_ids(env.root)) == 1
    a._hb_last -= 21                         # 21 s later the next one is written
    a.background_tick()
    assert len(tc.heartbeat_ids(env.root)) == 2


def test_heartbeat_is_a_new_file_per_beat_and_dev_reads_the_highest_id(env):
    a = make_agent(env)
    for _ in range(3):
        a.heartbeat(force=True)
    assert tc.heartbeat_ids(env.root)[-3:] == [n for n in range(tc.heartbeat_ids(env.root)[-1] - 2,
                                                                tc.heartbeat_ids(env.root)[-1] + 1)]
    assert len(tc.heartbeat_ids(env.root)) == 3
    assert dc._read_heartbeat(env.root)[1]
    b = make_agent(env)                      # a restarted agent continues after the highest id
    b.background_tick()
    assert tc.heartbeat_ids(env.root)[-1] == 4


def test_dev_deletes_heartbeats_older_than_five_minutes_but_keeps_the_newest(env):
    a = make_agent(env)
    for _ in range(4):
        a.heartbeat(force=True)
    ids = tc.heartbeat_ids(env.root)
    old = time.time() - 400
    for i in ids:                            # everything looks 6+ minutes old
        p = os.path.join(tc.heartbeat_dir(env.root), tc.id_name(i) + ".hb")
        os.utime(p, (old, old))
    dc._read_heartbeat(env.root)
    assert tc.heartbeat_ids(env.root) == [ids[-1]]
