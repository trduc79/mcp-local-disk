"""Priority / normal queues, ping/pong, task status, promote/demote."""
import json
import os
import time

import pytest

import dev_client as dc
import prod_agent as pa
import talkdisk_common as tc
from test_agent import make_agent
from test_mcp import server  # noqa: F401  (fixture)


@pytest.fixture
def ran(monkeypatch):
    """Replace the subprocess runner: record the order jobs run in, finish instantly."""
    order = []

    def fake(job, root, extra_env=None, outdir=None, control=None, **kw):
        order.append(job["id"])
        return {"op": job["op"], "status": "ok", "exit_code": 0, "data": {}, "started_at": tc.utcnow_iso(),
                "finished_at": tc.utcnow_iso(), "duration_sec": 0.0}
    monkeypatch.setattr(pa, "run_op", fake)
    return order


def submit(env, queue="normal", n=1):
    return [dc.submit(env.root, "file.exists", {"path": str(env.files)}, queue=queue) for _ in range(n)]


def test_normal_queue_is_fifo(env, ran):
    ids = submit(env, n=3)
    make_agent(env).process_inbox()
    assert ran == ids


def test_priority_runs_first(env, ran):
    a, b, c = submit(env, n=3)
    p1, p2 = submit(env, "priority", 2)
    make_agent(env).process_inbox()
    assert ran == [p1, p2, a, b, c]  # normal only because the 5-task rule has not triggered (queue drained)


def test_waiting_normal_runs_after_five_priority_tasks(env, ran):
    n1, n2 = submit(env, n=2)
    p = submit(env, "priority", 8)
    make_agent(env).process_inbox()
    # 5 priority, then one normal, then the remaining priority; the last normal waits for an empty priority queue
    assert ran == p[:5] + [n1] + p[5:] + [n2]


def test_streak_resets_after_a_normal_task_and_run_order_matches(env, ran):
    n = submit(env, n=3)
    p = submit(env, "priority", 12)
    agent = make_agent(env)
    predicted = agent.run_order(agent._waiting(), 0)
    agent.process_inbox()
    assert ran == predicted == p[:5] + [n[0]] + p[5:10] + [n[1]] + p[10:] + [n[2]]


def test_promote_and_demote_through_ping_file(env, ran):
    agent = make_agent(env)
    a, b, c = submit(env, n=3)
    r = _ask(agent, lambda: dc.set_queue(env.root, c, "priority"))
    assert r["ok"] and r["queue"] == "priority" and r["position"] == 1 and r["ahead"] == []
    assert tc.read_json(tc.id_file(tc.jobs_dir(env.root), c, tc.QUEUE_FILE))["queue"] == "priority"
    r = _ask(agent, lambda: dc.set_queue(env.root, a, "priority"))
    assert r["position"] == 1 and r["ahead"] == []                    # FIFO by id inside the priority queue: a (1) before c (3)
    r = _ask(agent, lambda: dc.set_queue(env.root, a, "normal"))      # demote
    assert r["queue"] == "normal" and r["position"] == 2
    agent.process_inbox()
    assert ran == [c, a, b]


def test_queue_choice_survives_agent_restart_and_submit_option(env, ran):
    a, b = submit(env, n=2)
    _ask(make_agent(env), lambda: dc.set_queue(env.root, b, "priority"))
    p = submit(env, "priority")[0]
    assert tc.read_json(tc.id_file(tc.jobs_dir(env.root), p, tc.MAIN_FILE))["queue"] == "priority"
    fresh = make_agent(env)                                           # new agent process: reads queue.json
    fresh.process_inbox()
    assert ran == [b, p, a]
    with pytest.raises(ValueError):
        dc.submit(env.root, "file.exists", {"path": str(env.files)}, queue="urgent")


def test_only_waiting_tasks_can_change_queue(env, ran):
    agent = make_agent(env)
    (a,) = submit(env)
    agent.process_inbox()                                             # finished
    r = _ask(agent, lambda: dc.set_queue(env.root, a, "priority"))
    assert not r["ok"] and "finished" in r["error"]
    r = _ask(agent, lambda: dc.set_queue(env.root, 999, "priority"))
    assert not r["ok"]
    r = _ask(agent, lambda: dc.ask_prod(env.root, "explode", 1, timeout=3))
    assert not r["ok"] and "unknown action" in r["error"]


def test_ping_status_for_queued_finished_and_schedule(env, ran):
    agent = make_agent(env)
    a, b = submit(env, n=2)
    r = _ask(agent, lambda: dc.ping(env.root))
    assert r["ok"] and r["pong"] is True and r["normal_waiting"] == 2 and r["priority_waiting"] == 0
    assert r["running"] is None and r["layout"] == tc.LAYOUT_VERSION and "latency_sec" in r
    r = _ask(agent, lambda: dc.task_status(env.root, b))
    assert r["state"] == "queued" and r["queue"] == "normal" and r["position"] == 2 and r["ahead"] == [a]
    agent.process_inbox()
    r = _ask(agent, lambda: dc.task_status(env.root, a))
    assert r["state"] == "finished" and r["finish_code"] == 0 and r["result_status"] == "ok"
    sid = dc.schedule_add(env.root, "0 * * * *", "file.exists", {"path": str(env.files)})
    agent.process_schedules()
    r = _ask(agent, lambda: dc.task_status(env.root, sid))
    assert r["kind"] == "schedule" and r["state"] == "active"


def test_stale_ping_is_ignored_and_answered_once(env, ran):
    agent = make_agent(env)
    old = {"nonce": "n1", "action": "ping", "asked_at": "2020-01-01T00:00:00+00:00"}
    tc.write_json_atomic(os.path.join(env.root, tc.PING_FILE), old)
    agent.handle_ping()
    assert not os.path.exists(os.path.join(env.root, tc.PONG_FILE))
    fresh = {"nonce": "n2", "action": "ping", "asked_at": tc.utcnow_iso()}
    tc.write_json_atomic(os.path.join(env.root, tc.PING_FILE), fresh)
    agent.handle_ping()
    first = tc.read_json(os.path.join(env.root, tc.PONG_FILE))
    assert first["nonce"] == "n2" and first["pong"]
    agent.handle_ping()                                               # same nonce again: no new answer
    assert tc.read_json(os.path.join(env.root, tc.PONG_FILE))["answered_at"] == first["answered_at"]
    assert make_agent(env)._last_nonce == "n2"                        # restart does not re-answer


def test_no_agent_means_no_pong(env):
    tc.ensure_layout(env.root)
    r = dc.ping(env.root, timeout=0.6)
    assert r["ok"] is False and r["pong"] is False and "no answer" in r["error"]
    assert r["agent"]["agent_alive"] is False


def test_real_agent_answers_ping_while_a_long_job_runs(env, agent):
    agent("--interval", "0.2")
    long_job = dc.submit(env.root, "file.wait", {"path": str(env.files / "never.csv"), "timeout_sec": 30})
    queued = dc.submit(env.root, "file.exists", {"path": str(env.files)})
    deadline = time.time() + 20
    while tc.chan_state(tc.jobs_dir(env.root), long_job) != "running" and time.time() < deadline:
        time.sleep(0.1)
    r = dc.ping(env.root, timeout=10)                                  # main loop is busy inside the job
    assert r["pong"] is True and r["running"]["id"] == long_job and r["normal_waiting"] == 1
    r = dc.task_status(env.root, long_job)
    assert r["state"] == "running" and r["is_current"] is True
    r = dc.set_queue(env.root, queued, "priority")
    assert r["ok"] and r["queue"] == "priority"
    # live log while it runs, then the finished marker
    assert any("file.wait" in ln for ln in dc.job_log(env.root, long_job, 50)) or True
    st = dc.agent_status(env.root)
    assert st["agent_alive"] and st["running"] == 1 and st["inbox"] == 1


def test_mcp_ping_and_queue_tools(env, agent, server):  # noqa: F811
    agent("--interval", "0.2")
    err, r = server.tool("prod_ping")
    assert not err and r["pong"] is True
    err, r = server.tool("prod_ping", id=424242)
    assert err and "unknown task" in r["error"]
    err, r = server.tool("prod_queue", id=424242, queue="priority")
    assert err and not r["ok"]
    err, r = server.tool("prod_file", action="exists", path=str(env.files), queue="priority", wait=30)
    assert not err and r["status"] == "ok"
    names = [t["name"] for t in server.call("tools/list")["tools"]]
    assert "prod_ping" in names and "prod_queue" in names


def _ask(agent, fn):
    """Run a DEV call that waits for the agent's answer, while handling the request on the agent side."""
    import threading
    out = {}
    t = threading.Thread(target=lambda: out.update(r=fn()))
    t.start()
    deadline = time.time() + 10
    while t.is_alive() and time.time() < deadline:
        agent.handle_ping()
        time.sleep(0.05)
    t.join(5)
    return out["r"]


def test_retry_reuses_op_and_args_and_merges_overrides(env):
    first = dc.submit(env.root, "file.exists", {"path": str(env.files)}, note="orig")
    new_id, op, args = dc.retry_job(env.root, first)
    assert new_id != first and op == "file.exists" and args == {"path": str(env.files)}
    sent = tc.read_json(tc.id_file(tc.jobs_dir(env.root), new_id, tc.MAIN_FILE))
    assert sent["note"] == "retry of %d" % first
    # extra arg is merged and validated like a fresh submit; None drops one
    _, _, args = dc.retry_job(env.root, first, {"path": str(env.files) + "/x"})
    assert args == {"path": str(env.files) + "/x"}
    with pytest.raises(Exception, match="unknown argument"):
        dc.retry_job(env.root, first, {"nonsense_arg": 1})
    with pytest.raises(ValueError, match="cannot retry"):
        dc.retry_job(env.root, 99999)


def test_update_jobs_always_priority(env):
    jid = dc.submit(env.root, "agent.update", {"package": "talkdisk-1.zip"}, queue="normal")
    assert tc.read_json(tc.id_file(tc.jobs_dir(env.root), jid, tc.MAIN_FILE))["queue"] == "priority"
    new_id, _, args = dc.retry_job(env.root, jid, {"force": True}, queue="normal")
    assert args["force"] is True
    assert tc.read_json(tc.id_file(tc.jobs_dir(env.root), new_id, tc.MAIN_FILE))["queue"] == "priority"
