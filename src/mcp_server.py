"""DEV side MCP server (stdio, stdlib only) for the prod bridge.

Registered for this folder in .mcp.json. Tools:

  prod_sql          read-only SELECT on a configured SQL Server host
  prod_file         list / exists / wait on the prod VM disk
  prod_blob         list / show / exists / wait / break_lease / head / read / parquet / parquet_stats
  prod_delta        info / head of a Delta table in blob storage
  prod_powershell   run a script (waits for human approval on prod in manual mode)
  prod_update       build + sign a code package; prod verifies, deploys, uv-syncs and restarts itself
  prod_result       fetch a job result      prod_status   is the prod agent alive
  prod_ping         pong from the prod agent, or its status for a task id
  prod_queue        promote / demote a waiting task between the priority and normal queue
  prod_retry        run an earlier task again, optionally with changed/extra args (e.g. force=true)
  prod_stop         kill a running task / cancel a waiting one
  prod_schedule_add / _list / _disable / _enable / _remove / _runs   cron schedules run by the prod agent
  dev_requests / dev_reply / dev_kv            requests PROD sends back to DEV
  dev_databricks    Databricks CLI on DEV (profiles -> prod workspaces): login / profiles / run

While running, a background thread answers prod's kv_* requests automatically.
"""

import json
import os
import sys
import threading
import time

from dotenv import load_dotenv

load_dotenv()
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dev_client as dc  # noqa: E402
import dev_responder as dr  # noqa: E402
import talkdisk_common as tc  # noqa: E402
import talkdisk_databricks as tdb  # noqa: E402
import talkdisk_metrics  # noqa: E402
import talkdisk_ops  # noqa: E402
import talkdisk_sql  # noqa: E402

PROTOCOL_VERSION = "2025-06-18"
MAX_WAIT = 300  # default and max block time of a tool call (5 min)
META = ("wait", "note", "action", "queue")

_WAITP = {"type": "number", "description": "Max seconds this call blocks (default and max %d). "
                                          "Set it above 60: a task can queue or run for minutes, and a short "
                                          "wait only returns the job id early. If not finished, returns the job "
                                          "id; use prod_result." % MAX_WAIT}
_NOTE = {"type": "string", "description": "Why this is being run (recorded in the prod audit log)"}
_URLDESC = ("https://<account>.blob.core.windows.net/<container>/<blob> (percent-escapes decoded; no SAS "
            "token). Gives account, container and blob name/path/prefix in one go. The account must still be "
            "allowlisted on prod.")
_ACCT = {"account": {"type": "string", "description": "Storage account (must be allowlisted on prod). Optional "
                                                     "with url; else defaults to prod's default account"},
         "container": {"type": "string", "description": "Optional with url"},
         "url": {"type": "string", "description": _URLDESC}}
_WAITARGS = {"timeout_sec": {"type": "number", "description": "wait: give up after (default 300, max 3600)"},
             "poll_sec": {"type": "number", "description": "wait: poll interval (default 10)"}}
_DATA_NOTE = " Avoid pulling customer PII or financial details; results land on DEV and in your context."


_QUEUE = {"type": "string", "enum": ["normal", "priority"],
          "description": "Prod runs the priority queue first; a waiting normal task still runs after every 5 "
                         "priority tasks. Default normal. Change later with prod_queue."}


def _schema(props, required):
    return {"type": "object", "properties": dict(props, note=_NOTE, wait=_WAITP, queue=_QUEUE),
            "required": required}


TOOLS = [
    {"name": "prod_sql",
     "description": "Run ONE read-only SELECT (or WITH ... SELECT) on a SQL Server host configured in the "
                    "prod .env. DML/DDL/EXEC are rejected. Use ? placeholders with params. Returns "
                    "columns and rows as JSON." + _DATA_NOTE,
     "inputSchema": _schema({
         "host": {"type": "string"}, "query": {"type": "string"}, "database": {"type": "string"},
         "params": {"type": "array", "items": {}}, "max_rows": {"type": "integer", "description": "default 1000"}},
         ["host", "query"])},
    {"name": "prod_file",
     "description": "Files on the PROD VM disk (only inside folders allowlisted on prod). action: "
                    "list (folder with size/timestamps; pattern, recursive), exists (path or glob), "
                    "wait (poll until path/glob exists; min_size, stable_sec = size unchanged for N s).",
     "inputSchema": _schema(dict({
         "action": {"type": "string", "enum": ["list", "exists", "wait"]},
         "path": {"type": "string", "description": "e.g. D:\\landing or D:\\landing\\*.csv"},
         "pattern": {"type": "string", "description": "list: glob on names, default *"},
         "recursive": {"type": "boolean"}, "include_dirs": {"type": "boolean"},
         "max_items": {"type": "integer"}, "min_size": {"type": "integer"},
         "stable_sec": {"type": "number"}}, **_WAITARGS), ["action", "path"])},
    {"name": "prod_blob",
     "description": "Azure Blob Storage via az CLI on prod. action: list (prefix; size, timestamps, tier, "
                    "lease), show (one blob's properties, status, lease), exists, wait (until exists), "
                    "break_lease (WRITE: breaks the blob lease), head (first N<=100 lines of a text blob), "
                    "read (text blob up to max_bytes, default 1MB), parquet (schema, row count, first "
                    "rows<=100, optional columns), parquet_stats (schema, row count, per-column min/max/null count from the "
                    "footer only; fetches just the last bytes, so it is cheap on big files). Pass `url` (a blob URL) instead of account/container/name, or "
                    "account+container+name." + _DATA_NOTE,
     "inputSchema": _schema(dict(dict(_ACCT, **{
         "action": {"type": "string", "enum": ["list", "show", "exists", "wait", "break_lease",
                                               "head", "read", "parquet", "parquet_stats"]},
         "name": {"type": "string", "description": "blob name (all actions except list)"},
         "prefix": {"type": "string"}, "max_items": {"type": "integer"},
         "lines": {"type": "integer"}, "max_bytes": {"type": "integer"},
         "rows": {"type": "integer"}, "columns": {"type": "array", "items": {"type": "string"}},
         "break_period": {"type": "integer", "description": "break_lease: seconds, default 0"}}),
         **_WAITARGS), ["action"])},
    {"name": "prod_delta",
     "description": "Delta table stored in blob storage. action: info (version, schema, partition "
                    "columns, recent history from the _delta_log), head (first rows<=100; optional "
                    "columns, version)." + _DATA_NOTE,
     "inputSchema": _schema(dict(_ACCT, **{
         "action": {"type": "string", "enum": ["info", "head"]},
         "path": {"type": "string", "description": "table folder inside the container"},
         "history": {"type": "integer"}, "rows": {"type": "integer"},
         "columns": {"type": "array", "items": {"type": "string"}}, "version": {"type": "integer"}}),
         ["action"])},
    {"name": "prod_powershell",
     "description": "Run a PowerShell script on prod. When the prod agent runs with --approval manual "
                    "(default), a person on prod must review and approve it first; this returns "
                    "state=awaiting_approval and the job id. Prefer the read-only tools when possible.",
     "inputSchema": _schema({"script": {"type": "string"},
                             "timeout_sec": {"type": "number", "description": "default 3600"}}, ["script"])},
    {"name": "prod_update",
     "description": "Update the PROD agent's code: builds a package from this repo's prod files, signs it with "
                    "TALKDISK_UPDATE_KEY and queues an agent.update job. Prod verifies the signature and file "
                    "hashes, deploys to its current location, runs `uv sync` if pyproject.toml/uv.lock changed, and "
                    "restarts itself (requires the restart loop in start_prod_agent.cmd). The job result is written "
                    "before the restart; confirm afterwards with prod_ping / prod_status (new agent_version). "
                    "Always runs in the priority queue. Never part of a schedule. force=true allows a package older than the installed one.",
     "inputSchema": {"type": "object", "properties": {
         "force": {"type": "boolean"}, "note": _NOTE, "wait": _WAITP}}},
    {"name": "prod_result",
     "description": "Result of a job id. Blocks up to `wait` seconds (default and max %d; set it above 60, "
                    "a job can run for minutes). A job that is not "
                    "finished returns its live log (log_tail); one that failed returns finish_code (non-zero) "
                    "and the last log lines, including errors the prod agent itself hit. log_lines sets "
                    "how many log lines to include (default 15)." % MAX_WAIT,
     "inputSchema": {"type": "object", "properties": {"id": {"type": "integer"},
                                                       "wait": {"type": "number", "description":
                                                                "max seconds to block (default and max %d; use above 60)" % MAX_WAIT},
                                                       "log_lines": {"type": "integer"}},
                     "required": ["id"]}},
    {"name": "prod_ping",
     "description": "Ping the PROD agent: returns pong=true (with what it is running now and how many tasks wait "
                    "in the priority and normal queues) when it answers, within a few seconds even if a long "
                    "job is running. With id, returns the agent's own status for that task: queue and position, "
                    "running time, result code, or schedule state. No answer means the agent is down or stuck.",
     "inputSchema": {"type": "object", "properties": {
         "id": {"type": "integer", "description": "task (job or schedule) id; omit for a plain ping"},
         "timeout_sec": {"type": "number", "description": "default 300"}}}},
    {"name": "prod_queue",
     "description": "Promote a waiting task to the priority queue (queue=priority) or demote it back (queue=normal). "
                    "Only tasks still waiting can move; a running task is never interrupted. Priority tasks run "
                    "first, oldest id first; a waiting normal task runs after every 5 priority tasks.",
     "inputSchema": {"type": "object", "properties": {
         "id": {"type": "integer"}, "queue": {"type": "string", "enum": ["priority", "normal"]},
         "timeout_sec": {"type": "number"}}, "required": ["id", "queue"]}},
    {"name": "prod_retry",
     "description": "Retry an earlier task (any status) as a NEW task with the same op and args, optionally "
                    "with extra or changed args merged over the original (null removes one). Example: retry a "
                    "failed prod_update with set={\"force\": true}. Args are validated like a fresh call; the "
                    "original stays in the history. Works while the old job's folder still exists (24 h).",
     "inputSchema": _schema({
         "id": {"type": "integer", "description": "the task to retry"},
         "set": {"type": "object", "description": "args to add/override, e.g. {\"force\": true}"}}, ["id"])},
    {"name": "prod_stop",
     "description": "Stop a task on prod via the ping channel. Running: its whole process tree is killed and it "
                    "finishes with status cancelled (exit code 130); partial effects of what it already did "
                    "remain. Waiting in a queue or for approval: it never runs. DEV also writes stop.json in the "
                    "task's folder so the queue cannot start it later. Either way the task ends as a finished "
                    "task (status cancelled) with its logs kept. Finished tasks cannot be stopped. For a schedule, stops the run in progress only; use "
                    "prod_schedule_disable / _remove to stop future runs.",
     "inputSchema": {"type": "object", "properties": {
         "id": {"type": "integer"}, "reason": {"type": "string", "description": "recorded in the task's log"},
         "timeout_sec": {"type": "number"}}, "required": ["id"]}},
    {"name": "prod_status", "description": "Is the PROD agent alive; queue and schedule counts.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "prod_history",
     "description": "Audit trail from the local jobs DB: who ran what (exact args + sha256), when it was "
                    "created, picked up, approved (by whom), started, finished; status, rows, durations. "
                    "Give id for one job, or op/limit for recent ones.",
     "inputSchema": {"type": "object", "properties": {
         "id": {"type": "integer"}, "op": {"type": "string"}, "limit": {"type": "integer"}}}},
    {"name": "prod_stats",
     "description": "Performance summary per operation: count, statuses, success rate, p50/p95 of queue "
                    "wait, approval wait, run time and total time; plus schedule run stats.",
     "inputSchema": {"type": "object", "properties": {
         "since": {"type": "string", "description": "ISO date, e.g. 2026-12-01"}, "op": {"type": "string"}}}},
    {"name": "prod_schedule_add",
     "description": "Schedule a catalog operation on prod with a 5-field cron expression "
                    "(minute hour day-of-month month day-of-week), e.g. '*/15 * * * *'. Runs until `days` "
                    "(default 7; prod caps at 30), or until the ISO timestamp `until` (replaces `days`). `max_runs` stops it after that many runs "
                    "(default 0 = no limit); with count_succeeded_only=true only successful runs count. op is e.g. sql.select, file.wait, blob.show, "
                    "powershell.run (needs one approval on prod). args are the op's arguments.",
     "inputSchema": {"type": "object", "properties": {
         "cron": {"type": "string"}, "op": {"type": "string", "enum": sorted(talkdisk_ops.OPS)},
         "args": {"type": "object"}, "days": {"type": "number"},
         "max_runs": {"type": "integer", "minimum": 0, "description": "stop after this many runs; 0 = no limit"},
         "count_succeeded_only": {"type": "boolean", "description": "only successful runs count toward max_runs"},
         "until": {"type": "string", "description": "ISO stop timestamp (no offset = UTC); replaces days"},
         "tz": {"type": "string", "enum": ["local", "utc"], "description": "default local (prod clock)"},
         "timeout_sec": {"type": "integer", "minimum": 1, "description": "kill each run after this many seconds; the run then ends with status timeout (default 3600)"},
         "note": _NOTE}, "required": ["cron", "op", "args"]}},
    {"name": "prod_schedule_list", "description": "List schedules with status, next run, last result.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "prod_schedule_disable",
     "description": "Pause a schedule without removing it. Give duration (e.g. 30m, 1h, 12h, 3d, 1d12h) or "
                    "until (ISO timestamp, no timezone = UTC) to resume automatically; give neither to keep it "
                    "disabled until prod_schedule_enable. Runs missed while paused are skipped, not caught up. "
                    "The schedule's own end date still applies.",
     "inputSchema": {"type": "object", "properties": {
         "id": {"type": "integer"}, "duration": {"type": "string"}, "until": {"type": "string"},
         "reason": {"type": "string"}}, "required": ["id"]}},
    {"name": "prod_schedule_enable", "description": "Resume a paused schedule immediately.",
     "inputSchema": {"type": "object", "properties": {"id": {"type": "integer"}}, "required": ["id"]}},
    {"name": "prod_schedule_remove", "description": "Remove a schedule (prod stops running it).",
     "inputSchema": {"type": "object", "properties": {"id": {"type": "integer"}}, "required": ["id"]}},
    {"name": "prod_schedule_runs", "description": "Latest run results of a schedule.",
     "inputSchema": {"type": "object", "properties": {"id": {"type": "integer"}, "limit": {"type": "integer"}},
                     "required": ["id"]}},
    {"name": "dev_requests",
     "description": "Questions PROD is waiting on (sent with talkdisk_prod.ask_dev). Answer with dev_reply.",
     "inputSchema": {"type": "object", "properties": {"job_id": {"type": "integer"}}}},
    {"name": "dev_reply",
     "description": "Answer a pending PROD question by request id; decline=true refuses. Never send secrets.",
     "inputSchema": {"type": "object", "properties": {
         "id": {"type": "integer"}, "answer": {"type": "string"}, "decline": {"type": "boolean"}},
         "required": ["id", "answer"]}},
    {"name": "dev_databricks",
     "description": "Databricks CLI on the DEV machine, which is logged in to PROD workspaces through named "
                    "profiles. action=run: executes `databricks <args> --profile <profile>`; args is the word "
                    "list, e.g. [\"jobs\",\"list\"] or [\"jobs\",\"get-run\",\"123\"]; read-only verbs "
                    "(list*, get*, exists, ls, cat, `api get`) unless DEV allows writes; auth/secrets/tokens "
                    "groups are blocked; output is JSON by default. action=login: `databricks auth login --host "
                    "<host> --profile <profile>` (OAuth in a browser on DEV, a person must finish it; use when "
                    "run reports the profile is unauthenticated). action=profiles: list configured profiles. "
                    "Runs locally, not through the prod agent." + _DATA_NOTE,
     "inputSchema": {"type": "object", "properties": {
         "action": {"type": "string", "enum": ["run", "login", "profiles"]},
         "profile": {"type": "string", "description": "Profile name in ~/.databrickscfg (required for run and login)"},
         "args": {"type": "array", "items": {"type": "string"},
                  "description": "run: CLI words after `databricks`, without --profile"},
         "host": {"type": "string", "description": "login: https://adb-<id>.<n>.azuredatabricks.net"},
         "timeout_sec": {"type": "number", "description": "default 300, max 3600"},
         "output_json": {"type": "boolean", "description": "run: append --output json (default true)"}},
         "required": ["action"]}},
    {"name": "dev_kv",
     "description": "Read/update the DEV-side key-value store prod uses via kv_get/kv_set. op: get|set|delete|list.",
     "inputSchema": {"type": "object", "properties": {
         "op": {"type": "string", "enum": ["get", "set", "delete", "list"]},
         "key": {"type": "string"}, "value": {}, "prefix": {"type": "string"}}, "required": ["op"]}},
]

OP_FOR_TOOL = {"prod_sql": lambda a: "sql.select",
               "prod_file": lambda a: "file." + str(a.get("action", "")),
               "prod_blob": lambda a: "blob." + str(a.get("action", "")),
               "prod_delta": lambda a: "delta." + str(a.get("action", "")),
               "prod_powershell": lambda a: "powershell.run"}


def _dump(obj):
    return json.dumps(obj, indent=2, ensure_ascii=False)


def _wait_for_job(root, job_id, wait, log_lines=None):
    """Wait for a result; return early if the job needs approval or asks dev a question.

    While a job is not finished the reply carries `log_tail` (its live log.log on the share); a job that
    did not succeed carries the last lines of its log too, so prod-side errors are visible on DEV."""
    deadline = time.time() + wait

    def live(d):
        d["log_tail"] = dc.job_log(root, job_id, log_lines or 15)
        return d

    while True:
        res = dc.get_result(root, job_id, wait=0)
        if res is not None:
            failed = res.get("finish_code") != 0
            if failed or log_lines:
                res["log_tail"] = dc.job_log(root, job_id, log_lines or 15)
            return _dump(res), res.get("status") not in ("ok", "not_met")
        if tc.chan_state(tc.jobs_dir(root), job_id) == "awaiting_approval":
            return _dump(live({"id": job_id, "state": "awaiting_approval",
                               "hint": "a person on prod must run `python src/prod_agent.py approve %d`; "
                                       "then call prod_result(id=%d, wait=...)" % (job_id, job_id)})), False
        asks = dr.list_asks(root, job_id)
        if asks:
            return _dump(live({"id": job_id, "state": "waiting_for_dev", "questions": asks,
                               "hint": "answer with dev_reply, then call prod_result(id=%d)" % job_id})), False
        if time.time() >= deadline:
            return _dump(live({"id": job_id, "state": dc.job_state(root, job_id),
                               "hint": "not finished yet; call prod_result later"})), False
        time.sleep(1.0)


def call_tool(name, args):
    root = tc.resolve_root(None)
    if name in OP_FOR_TOOL:
        op = OP_FOR_TOOL[name](args)
        if op not in talkdisk_ops.OPS:
            raise ValueError("unknown action for %s: %r" % (name, args.get("action")))
        op_args = {k: v for k, v in args.items() if k not in META and v is not None}
        job_id = dc.submit(root, op, op_args, note=args.get("note") or "mcp:" + name,
                           queue=args.get("queue") or "normal")
        return _wait_for_job(root, job_id, min(float(args.get("wait", MAX_WAIT)), MAX_WAIT))
    if name == "prod_update":
        job_id, pkg = dc.update_prod(root, force=bool(args.get("force")), note=args.get("note") or "mcp:prod_update")
        text, is_err = _wait_for_job(root, job_id, min(float(args.get("wait", MAX_WAIT)), MAX_WAIT))
        return json.dumps({"package": {k: pkg[k] for k in ("name", "sha256", "agent_version", "created_at")},
                           "job": json.loads(text)}, indent=2, ensure_ascii=False), is_err
    if name == "prod_retry":
        new_id, op, new_args = dc.retry_job(root, int(args["id"]), args.get("set"), note=args.get("note") or "",
                                            queue=args.get("queue"))
        text, is_err = _wait_for_job(root, new_id, min(float(args.get("wait", MAX_WAIT)), MAX_WAIT))
        return json.dumps({"retry_of": int(args["id"]), "new_id": new_id, "op": op, "args": new_args,
                           "job": json.loads(text)}, indent=2, ensure_ascii=False), is_err
    if name == "prod_result":
        return _wait_for_job(root, int(args["id"]), min(float(args.get("wait", MAX_WAIT)), MAX_WAIT),
                             int(args["log_lines"]) if args.get("log_lines") else None)
    if name == "prod_ping":
        timeout = float(args.get("timeout_sec") or 300)
        res = dc.task_status(root, int(args["id"]), timeout) if args.get("id") is not None else dc.ping(root, timeout)
        return _dump(res), not res.get("ok")
    if name == "prod_stop":
        res = dc.stop_task(root, int(args["id"]), args.get("reason", ""), float(args.get("timeout_sec") or 300))
        return _dump(res), not res.get("ok")
    if name == "prod_queue":
        res = dc.set_queue(root, int(args["id"]), args["queue"], float(args.get("timeout_sec") or 300))
        return _dump(res), not res.get("ok")
    if name == "prod_status":
        return _dump(dc.agent_status(root)), False
    if name == "prod_history":
        talkdisk_metrics.sync(root)
        return _dump(talkdisk_metrics.history(None, args.get("limit", 20), args.get("op"), args.get("id"))), False
    if name == "prod_stats":
        talkdisk_metrics.sync(root)
        return _dump(talkdisk_metrics.stats(None, args.get("since"), args.get("op"))), False
    if name == "prod_schedule_add":
        sid = dc.schedule_add(root, args["cron"], args["op"], args.get("args") or {},
                              args.get("days", 7), args.get("tz", "local"),
                              timeout=int(args.get("timeout_sec") or 3600), note=args.get("note") or "mcp:schedule",
                              max_runs=args.get("max_runs", 0),
                              count_succeeded_only=bool(args.get("count_succeeded_only")),
                              until=args.get("until"))
        out = {"id": sid, "state": "registered; prod agent picks it up within seconds"}
        if talkdisk_ops.needs_approval(args["op"]):
            out["hint"] = "needs approval on prod: python src/prod_agent.py approve %d" % sid
        return _dump(out), False
    if name == "prod_schedule_disable":
        ctl = dc.schedule_disable(root, int(args["id"]), args.get("duration"), args.get("until"),
                                  args.get("reason", ""))
        return _dump({"id": ctl["id"], "disabled_until": ctl["until"] or "until enabled",
                      "state": "paused; prod agent applies it within seconds"}), False
    if name == "prod_schedule_enable":
        return _dump({"id": args["id"], "enabled": True,
                      "was_disabled": dc.schedule_enable(root, int(args["id"]))}), False
    if name == "prod_schedule_list":
        return _dump(dc.schedule_list(root)), False
    if name == "prod_schedule_remove":
        return _dump({"id": args["id"], "removed": dc.schedule_remove(root, int(args["id"]))}), False
    if name == "prod_schedule_runs":
        return _dump(dc.schedule_runs(root, int(args["id"]), int(args.get("limit", 5)))), False
    if name == "dev_requests":
        jid = args.get("job_id")
        return _dump(dr.list_asks(root, int(jid) if jid is not None else None)), False
    if name == "dev_reply":
        return _dump(dr.reply(root, int(args["id"]), args["answer"], bool(args.get("decline")), by="dev-ai")), False
    if name == "dev_databricks":
        action = args.get("action")
        if action == "run":
            res = tdb.run(args.get("profile"), args.get("args"), args.get("timeout_sec"),
                          args.get("output_json", True))
        elif action == "login":
            res = tdb.login(args.get("profile"), args.get("host"), args.get("timeout_sec"))
        elif action == "profiles":
            res = tdb.profiles(args.get("timeout_sec"))
        else:
            raise ValueError("unknown action for dev_databricks: %r" % action)
        return _dump(res), bool(res.get("exit_code") != 0)
    if name == "dev_kv":
        op = args["op"]
        if op == "get":
            r = dr.kv_get(args["key"])
        elif op == "set":
            r = dr.kv_set(args["key"], args.get("value"), "dev-ai")
        elif op == "delete":
            r = dr.kv_delete(args["key"])
        else:
            r = dr.kv_list(args.get("prefix", ""))
        return _dump(r), False
    raise ValueError("unknown tool %s" % name)


def handle(msg):
    method = msg.get("method")
    if method == "initialize":
        return {"protocolVersion": msg.get("params", {}).get("protocolVersion", PROTOCOL_VERSION),
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "talkdisk", "version": "0.3.0"}}
    if method == "ping":
        return {}
    if method == "tools/list":
        return {"tools": TOOLS}
    if method == "tools/call":
        p = msg.get("params", {})
        try:
            text, is_error = call_tool(p.get("name"), p.get("arguments") or {})
        except (Exception, SystemExit) as exc:  # noqa: BLE001
            text, is_error = "%s: %s" % (type(exc).__name__, exc), True
        return {"content": [{"type": "text", "text": text}], "isError": is_error}
    raise LookupError(method)


def _sync_forever(root, interval=10.0):
    """Copy result timings into the jobs DB before the share's 1-day cleanup removes them."""
    while True:
        try:
            talkdisk_metrics.sync(root)
        except Exception:  # noqa: BLE001
            pass
        time.sleep(interval)


def start_responder():
    root = os.environ.get(tc.ROOT_ENV)
    if root:
        threading.Thread(target=dr.serve_forever, args=(root,), daemon=True, name="talkdisk-responder").start()
        threading.Thread(target=_sync_forever, args=(root,), daemon=True, name="talkdisk-metrics").start()


def main():
    talkdisk_sql.load_env_file()  # DEV .env (TALKDISK_ROOT, TALKDISK_DATABRICKS_*, ...); real env wins
    start_responder()
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        if "id" not in msg:
            continue
        try:
            reply = {"jsonrpc": "2.0", "id": msg["id"], "result": handle(msg)}
        except LookupError:
            reply = {"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32601, "message": "Method not found"}}
        sys.stdout.write(json.dumps(reply) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
