"""Read-only web dashboard: JSON endpoints, host check, no result data, no HTML injection, no writes."""
import json
import time
import threading
import urllib.error
import urllib.request

import pytest

import dev_client as dc
import talkdisk_common as tc
import talkdisk_web as tw


@pytest.fixture
def serve(env):
    servers = []

    def start(role):
        srv = tw.make_server(role, env.root, port=0, approval_dir=env.approval_dir)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        servers.append(srv)
        return "http://127.0.0.1:%d" % srv.server_address[1]
    yield start
    for s in servers:
        s.shutdown()
        s.server_close()


def get(url, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def test_pages_and_overview_both_roles(env, agent, serve):
    agent()
    for role in ("dev", "prod"):
        base = serve(role)
        code, html = get(base + "/")
        assert code == 200 and 'const ROLE="%s"' % role in html and "<script src" not in html
        code, body = get(base + "/api/overview")
        o = json.loads(body)
        assert code == 200 and o["agent"]["alive"] and o["role"] == role and "disk" in o, (role, o["agent"], o["data_source"])


def test_jobs_listing_detail_and_no_result_data(env, agent, serve):
    (env.files / "secret.csv").write_text("x")
    agent()
    j = dc.submit(env.root, "file.list", {"path": str(env.files)}, note="<img src=x onerror=alert(1)>")
    assert dc.get_result(env.root, j, wait=20, poll=0.1)["status"] == "ok"
    base = serve("prod")
    tw.write_snapshot(env.root)       # the running agent does this every 5 s; do not wait for it
    jobs = json.loads(get(base + "/api/jobs")[1])
    assert jobs[0]["id"] == j and jobs[0]["state"] == "finished" and jobs[0]["status"] == "ok"
    code, body = get(base + "/api/job?id=%d" % j)
    assert code == 200 and "secret.csv" not in body           # result data is never served
    assert json.loads(body)["log"]
    assert get(base + "/api/job?id=999")[0] == 404
    assert get(base + "/api/job?id=abc")[0] == 400
    # the page renders everything through esc(): the note reaches the browser as JSON text only
    assert "innerHTML" in get(base + "/")[1] and "const esc=" in get(base + "/")[1]


def test_rejects_foreign_host_header(env, serve):
    base = serve("dev")
    assert get(base + "/api/overview", {"Host": "evil.example.com"})[0] == 403
    assert get(base + "/api/overview", {"Host": "localhost:8765"})[0] == 200


def test_role_specific_endpoints(env, serve):
    dev, prod = serve("dev"), serve("prod")
    assert get(dev + "/api/stats")[0] == 200 and get(dev + "/api/history")[0] == 200
    assert get(dev + "/api/approvals")[0] == 404 and get(prod + "/api/stats")[0] == 404
    assert get(dev + "/api/kv")[0] == 200 and get(dev + "/api/asks")[0] == 200
    code, body = get(prod + "/api/config")
    cfg = json.loads(body)
    assert code == 200 and "file.list" in cfg["ops"] and all(isinstance(v, bool) for v in cfg["env_set"].values())


def test_approvals_listed_read_only(env, serve):
    import prod_agent as pa
    ap = pa.Approvals(env.approval_dir)
    ap.request("job-7", {"key": "job-7", "id": 7, "op": "powershell.run", "args": {"script": "Get-Date"},
                         "hash": "h", "submitted_by": "dev", "requested_at": tc.utcnow_iso()})
    base = serve("prod")
    a = json.loads(get(base + "/api/approvals")[1])
    assert a["pending"][0]["key"] == "job-7" and "approve 7" in a["pending"][0]["cli"]
    # the POST is guarded like every other write: no token, no decision
    assert post(base + "/api/approve", {"key": "job-7"})[0] == 403 and ap.decision("job-7") is None
    assert post(serve("dev") + "/api/approve", {"key": "job-7"})[0] == 501
    tok = _token(base)
    assert post(base + "/api/approve", {"key": "../x"}, {"X-Talkdisk-Token": tok})[0] == 400
    code, body = post(base + "/api/approve", {"key": "job-7"}, {"X-Talkdisk-Token": tok})
    d = ap.decision("job-7")
    assert code == 200 and d["approved"] is True and d["hash"] == "h" and d["by"].endswith("(web)")
    assert post(base + "/api/reject", {"key": "job-7"}, {"X-Talkdisk-Token": tok})[0] == 400   # already decided


def test_reject_from_web(env, serve):
    import prod_agent as pa
    ap = pa.Approvals(env.approval_dir)
    ap.request("job-8", {"key": "job-8", "id": 8, "op": "powershell.run", "args": {}, "hash": "h2",
                         "submitted_by": "dev", "requested_at": tc.utcnow_iso()})
    base = serve("prod")
    assert post(base + "/api/reject", {"key": "job-8", "reason": "no"}, {"X-Talkdisk-Token": _token(base)})[0] == 200
    d = ap.decision("job-8")
    assert d["approved"] is False and d["reason"] == "no"


def test_schedules_and_prod_requests(env, serve):
    sid = dc.schedule_add(env.root, "*/5 * * * *", "file.list", {"path": str(env.files)}, note="n")
    base = serve("dev")
    s = json.loads(get(base + "/api/schedules")[1])
    assert s[0]["cron"] == "*/5 * * * *" and s[0]["op"] == "file.list"
    assert get(base + "/api/prod_requests")[0] == 200 and get(base + "/api/agent_log")[0] == 200


def test_schedule_detail_runs_and_run_log_without_result_data(env, serve):
    import os
    sid = dc.schedule_add(env.root, "* * * * *", "file.list", {"path": str(env.files)}, note="n")
    run = os.path.join(tc.id_dir(tc.schedules_dir(env.root), sid), "runs", "20261203T2152")
    os.makedirs(run)
    tc.write_json_atomic(os.path.join(run, tc.RESULT_FILE), {"status": "ok", "duration_sec": 1.5, "data": {"secret": "X"}})
    tc.log_line(run, "hello from the run")
    tc.write_finished(run, 0)
    base = serve("dev")
    d = json.loads(get(base + "/api/schedule?id=%d" % sid)[1])
    assert d["args"]["path"] == str(env.files) and d["runs_total"] == 1 and d["runs"][0]["run"] == "20261203T2152"
    code, body = get(base + "/api/schedule?id=%d&run=20261203T2152" % sid)
    r = json.loads(body)
    assert code == 200 and r["status"] == "ok" and any("hello from the run" in x for x in r["log"])
    assert "secret" not in body
    assert get(base + "/api/schedule?id=%d&run=..%%2F.." % sid)[0] == 404
    assert get(base + "/api/schedule?id=999")[0] == 404


# ---- the one write: DEV "Deploy" tab queues a signed agent.update

def post(url, body=None, headers=None):
    req = urllib.request.Request(url, data=json.dumps(body or {}).encode(), method="POST",
                                 headers=dict({"Content-Type": "application/json"}, **(headers or {})))
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def _token(srv_url):
    import re
    return re.search(r'TOKEN="([^"]+)"', get(srv_url + "/")[1]).group(1)


def test_deploy_info_and_push(env, serve, monkeypatch):
    monkeypatch.setenv("TALKDISK_UPDATE_KEY", "k" * 40)
    base = serve("dev")
    info = json.loads(get(base + "/api/deploy")[1])
    assert info["key_ok"] and info["local_version"]
    tok = _token(base)
    code, body = post(base + "/api/update", {"note": "from web"}, {"X-Talkdisk-Token": tok})
    r = json.loads(body)
    assert code == 200 and r["ok"] and r["preparing"]
    deadline = time.time() + 20      # built in the background: the job is visible at once, `queued` once it is ready
    while True:
        jobs = json.loads(get(base + "/api/jobs")[1])
        assert jobs[0]["id"] == r["job_id"] and jobs[0]["op"] == "agent.update"
        if jobs[0]["state"] == "queued" or time.time() > deadline:
            break
        assert jobs[0]["state"] == "preparing"
        time.sleep(0.05)
    assert jobs[0]["state"] == "queued"


def test_deploy_post_is_guarded(env, serve, monkeypatch):
    monkeypatch.setenv("TALKDISK_UPDATE_KEY", "k" * 40)
    base = serve("dev")
    tok = _token(base)
    assert post(base + "/api/update")[0] == 403                                            # no token
    assert post(base + "/api/update", None, {"X-Talkdisk-Token": "x" * 32})[0] == 403      # wrong token
    assert post(base + "/api/update", None, {"X-Talkdisk-Token": tok, "Origin": "http://evil.example"})[0] == 403
    assert post(base + "/api/update", None, {"X-Talkdisk-Token": tok, "Host": "evil.example"})[0] == 403
    assert json.loads(get(base + "/api/jobs")[1]) == []                                    # nothing was queued


def test_prod_has_no_deploy_endpoint(env, serve):
    base = serve("prod")
    assert post(base + "/api/update")[0] == 501
    assert post(base + "/api/stop_agent")[0] == 501
    assert get(base + "/api/deploy")[0] == 404
    assert "pushProd" in get(serve("dev") + "/")[1]


def test_deploy_without_key_reports_error(env, serve, monkeypatch):
    import talkdisk_update as tu
    monkeypatch.delenv("TALKDISK_UPDATE_KEY", raising=False)
    monkeypatch.setattr(tu.talkdisk_sql, "_ensure_env", lambda: None)
    base = serve("dev")
    assert json.loads(get(base + "/api/deploy")[1])["key_ok"] is False
    code, body = post(base + "/api/update", None, {"X-Talkdisk-Token": _token(base)})
    assert code == 500 and "TALKDISK_UPDATE_KEY" in body


def test_prod_dashboard_reads_the_agents_local_snapshot(env, agent, serve):
    (env.files / "a.csv").write_text("x")
    agent()
    j = dc.submit(env.root, "file.list", {"path": str(env.files)}, note="snap")
    assert dc.get_result(env.root, j, wait=20, poll=0.1)["status"] == "ok"
    base = serve("prod")
    tw.write_snapshot(env.root)
    # the share is no longer needed: remove the job folder, the dashboard still shows it from local disk
    import shutil
    shutil.rmtree(tc.id_dir(tc.jobs_dir(env.root), j))
    o = json.loads(get(base + "/api/overview")[1])
    assert "local snapshot" in o["data_source"] and o["agent"]["alive"]
    jobs = json.loads(get(base + "/api/jobs")[1])
    assert jobs[0]["id"] == j and jobs[0]["status"] == "ok"
    code, body = get(base + "/api/job?id=%d" % j)
    assert code == 200 and json.loads(body)["log"] and "a.csv" not in body


def test_stale_snapshot_is_ignored(env):
    tw.write_snapshot(env.root)
    assert tw.read_snapshot() is not None
    assert tw.read_snapshot(max_age=-1) is None


def test_schedule_stop_and_retry_endpoints_on_both_dashboards(env, serve):
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    for role in ("dev", "prod"):
        base = serve(role)
        tok = _token(base)
        h = {"X-Talkdisk-Token": tok}
        assert post(base + "/api/schedule_stop", {"id": sid}, h)[0] == 409      # nothing running
        assert post(base + "/api/schedule_retry", {"id": sid}, h)[0] == 409     # nothing failed
        assert post(base + "/api/schedule_stop", {"id": sid})[0] == 403         # token required
        assert post(base + "/api/schedule_stop", {"id": 9999}, h)[0] == 400


def test_job_stop_on_both_dashboards_and_rerun_on_dev_only(env, agent, serve):
    import os
    waiting = dc.submit(env.root, "file.list", {"path": str(env.files)})        # no agent yet: stays queued
    dev, prod = serve("dev"), serve("prod")
    hd, hp = {"X-Talkdisk-Token": _token(dev)}, {"X-Talkdisk-Token": _token(prod)}
    assert post(dev + "/api/job_rerun", {"id": waiting}, hd)[0] == 409           # not finished yet
    assert post(prod + "/api/job_rerun", {"id": waiting}, hp)[0] == 501          # jobs are only created on DEV
    assert post(prod + "/api/job_stop", {"id": waiting}, hp)[0] == 200
    stop = tc.read_json(tc.id_file(tc.jobs_dir(env.root), waiting, tc.STOP_FILE))
    assert "prod dashboard" in stop["reason"]
    agent()                                                                      # the queue honours stop.json
    assert dc.get_result(env.root, waiting, wait=20, poll=0.1)["status"] == "cancelled"
    assert post(dev + "/api/job_stop", {"id": waiting}, hd)[0] == 409            # finished now
    assert post(dev + "/api/job_stop", {"id": 9999}, hd)[0] == 400
    code, body = post(dev + "/api/job_rerun", {"id": waiting}, hd)
    new = json.loads(body)
    assert code == 200 and new["id"] > waiting and new["rerun_of"] == waiting
    assert dc.get_result(env.root, new["id"], wait=20, poll=0.1)["status"] == "ok"


def test_force_stop_closes_an_orphaned_running_schedule_run(env, serve):
    import os
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    run = os.path.join(tc.id_dir(tc.schedules_dir(env.root), sid), "runs", "20261203T2203")
    os.makedirs(run)
    tc.log_line(run, "RUN op=file.exists")                      # started, then the agent died: no result, no marker
    base = serve("dev")
    h = {"X-Talkdisk-Token": _token(base)}
    code, body = post(base + "/api/schedule_stop", {"id": sid}, h)               # plain Stop: no agent has it
    assert code == 409 and "Force stop" in json.loads(body)["error"]
    assert post(base + "/api/schedule_stop", {"id": sid, "run": "..", "force": True}, h)[0] == 400
    code, body = post(base + "/api/schedule_stop", {"id": sid, "run": "20261203T2203", "force": True}, h)
    assert code == 200 and json.loads(body)["closed_orphan"] is True
    d = json.loads(get(base + "/api/schedule?id=%d&run=20261203T2203" % sid)[1])
    assert d["status"] == "cancelled" and d["finish_code"] == 130 and any("FORCE STOPPED" in x for x in d["log"])
    assert post(base + "/api/schedule_stop", {"id": sid, "run": "20261203T2203", "force": True}, h)[0] == 409


def test_deleted_schedule_is_flagged_and_listed_last(env, serve):
    import os
    sid = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    tc.write_json_atomic(tc.id_file(tc.schedules_dir(env.root), sid, tc.STATE_FILE), {"id": sid, "status": "active", "op": "file.exists",
                                                                              "cron": "* * * * *", "tz": "local"})   # as the agent writes it
    base = serve("dev")
    h = {"X-Talkdisk-Token": _token(base)}
    assert [x["id"] for x in json.loads(get(base + "/api/schedules")[1])] == [sid]
    assert post(base + "/api/schedule_delete", {"id": sid}, h)[0] == 200
    assert os.path.exists(tc.id_file(tc.schedules_dir(env.root), sid, tc.STATE_FILE))   # history is left behind
    gone = json.loads(get(base + "/api/schedules")[1])      # still listed (history), flagged, so the UI can hide it
    assert [(x["id"], x["deleted"], x["status"], x["op"]) for x in gone] == [(sid, True, "removed", "file.exists")]
    keep = dc.schedule_add(env.root, "* * * * *", "file.exists", {"path": str(env.files)})
    ids = [(x["id"], x["deleted"]) for x in json.loads(get(base + "/api/schedules")[1])]
    assert ids == [(keep, False), (sid, True)]               # deleted ones come last
    assert json.loads(get(base + "/api/overview")[1])["schedules"] == 1   # and do not count

def test_dismiss_agent_error(tmp_path, monkeypatch):
    import json
    import talkdisk_web as w
    monkeypatch.setattr(w, "local_dir", lambda: str(tmp_path / "local"))
    root = tmp_path / "root"
    root.mkdir()
    (root / "agent.last_error.json").write_text(json.dumps({"type": "PermissionError"}))
    w.dismiss_agent_error(str(root))
    assert not (root / "agent.last_error.json").exists()
    assert (root / "agent.last_error.dismissed.json").exists()
    w.dismiss_agent_error(str(root))          # nothing to dismiss: no error
