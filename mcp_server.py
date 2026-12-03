"""DEV side MCP server (stdio, stdlib only) exposing the prod bridge as tools.

Register with Claude Code:
    claude mcp add talkdisk -e TALKDISK_ROOT=/mnt/c/talkdisk -- \
        python3 /home/t/clone/mcp-talking-disk/mcp_server.py

Tools:
  dev -> prod : prod_run, prod_submit, prod_result, prod_status
  prod -> dev : dev_requests, dev_reply, dev_kv
While running, a background thread answers prod's kv_* requests automatically.
"""

import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import dev_client as dc  # noqa: E402
import dev_responder as dr  # noqa: E402
import talkdisk_common as tc  # noqa: E402

PROTOCOL_VERSION = "2025-06-18"
MAX_WAIT = 240  # keep each tool call well under the harness's MCP call timeout

_JOB_PROPS = {
    "kind": {"type": "string", "enum": ["python", "powershell", "cmd"],
             "description": "python = Python code; powershell = PowerShell script; cmd = cmd.exe command line"},
    "code": {"type": "string", "description": "Code / command to run on the PROD machine"},
    "timeout": {"type": "integer", "description": "Max run seconds on prod (default 600)"},
    "note": {"type": "string", "description": "Why this is being run (recorded in prod audit log)"},
}

TOOLS = [
    {
        "name": "prod_run",
        "description": (
            "Run code on the PRODUCTION machine (has az, databricks CLI, SQL Server ODBC driver, "
            "network shares) and wait for stdout/stderr. Secrets are in prod env vars; read them "
            "via os.environ, never put them in code. Avoid returning customer PII or financial data."
        ),
        "inputSchema": {"type": "object", "properties": dict(_JOB_PROPS, wait={
            "type": "number", "description": "Max seconds to block waiting (default and max %d). If the job is still running, returns its id; then poll prod_result." % MAX_WAIT}),
            "required": ["kind", "code"]},
    },
    {
        "name": "prod_submit",
        "description": "Queue code on PROD without waiting. Returns the job id for prod_result.",
        "inputSchema": {"type": "object", "properties": _JOB_PROPS, "required": ["kind", "code"]},
    },
    {
        "name": "prod_result",
        "description": "Get the result of a job id (optionally wait up to `wait` seconds, max %d)." % MAX_WAIT,
        "inputSchema": {"type": "object", "properties": {
            "id": {"type": "integer"}, "wait": {"type": "number"}}, "required": ["id"]},
    },
    {
        "name": "prod_status",
        "description": "Check whether the PROD agent is alive and how many jobs are queued.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "dev_requests",
        "description": (
            "List questions that PROD jobs are waiting on (sent with ask_dev on prod). "
            "Answer each with dev_reply. Optionally filter by job_id."
        ),
        "inputSchema": {"type": "object", "properties": {"job_id": {"type": "integer"}}},
    },
    {
        "name": "dev_reply",
        "description": (
            "Answer a pending PROD question by request id. The waiting prod job receives `answer` "
            "as text. Set decline=true to refuse (the prod job gets an error). Never send secrets."
        ),
        "inputSchema": {"type": "object", "properties": {
            "id": {"type": "integer"}, "answer": {"type": "string"},
            "decline": {"type": "boolean"}}, "required": ["id", "answer"]},
    },
    {
        "name": "dev_kv",
        "description": (
            "Read/update the DEV-side key-value store that PROD jobs read and write with "
            "kv_get/kv_set. op: get | set | delete | list. Values are JSON."
        ),
        "inputSchema": {"type": "object", "properties": {
            "op": {"type": "string", "enum": ["get", "set", "delete", "list"]},
            "key": {"type": "string"}, "value": {}, "prefix": {"type": "string"}},
            "required": ["op"]},
    },
]


def _wait_for_job(root, job_id, wait):
    """Wait for a job result, but return early if the job asks dev a question."""
    deadline = time.time() + wait
    while True:
        res = dc.get_result(root, job_id, wait=0)
        if res is not None:
            return _format(res)
        asks = dr.list_asks(root, job_id)
        if asks:
            return json.dumps({
                "id": job_id, "state": "waiting_for_dev",
                "questions": asks,
                "hint": "the prod job is blocked on these questions: answer with dev_reply, "
                        "then call prod_result(id=%d, wait=...)" % job_id,
            }, ensure_ascii=False, indent=2), False
        if time.time() >= deadline:
            return json.dumps({"id": job_id, "state": dc.job_state(root, job_id),
                               "hint": "not finished yet; call prod_result later"}), False
        time.sleep(1.0)


def _format(res):
    meta = {k: v for k, v in res.items() if k not in ("stdout", "stderr")}
    parts = ["meta: " + json.dumps(meta)]
    if res.get("stdout"):
        parts.append("--- stdout ---\n" + res["stdout"])
    if res.get("stderr"):
        parts.append("--- stderr ---\n" + res["stderr"])
    return "\n".join(parts), res.get("status") != "ok"


def call_tool(name, args):
    root = tc.resolve_root(None)
    if name == "prod_status":
        return json.dumps(dc.agent_status(root), indent=2), False
    if name == "prod_result":
        return _wait_for_job(root, int(args["id"]), min(float(args.get("wait", 0)), MAX_WAIT))
    if name == "dev_requests":
        jid = args.get("job_id")
        return json.dumps(dr.list_asks(root, int(jid) if jid is not None else None),
                          ensure_ascii=False, indent=2), False
    if name == "dev_reply":
        resp = dr.reply(root, int(args["id"]), args["answer"], bool(args.get("decline")), by="dev-ai")
        return json.dumps(resp, ensure_ascii=False), False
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
        return json.dumps(r, ensure_ascii=False, indent=2), False
    if name in ("prod_run", "prod_submit"):
        timeout = int(args.get("timeout", 600))
        job_id = dc.submit(root, args["kind"], args["code"], timeout=timeout,
                           note=args.get("note", "") or "mcp")
        if name == "prod_submit":
            return json.dumps({"id": job_id, "state": "queued"}), False
        return _wait_for_job(root, job_id, min(float(args.get("wait", MAX_WAIT)), MAX_WAIT))
    raise ValueError("unknown tool %s" % name)


def handle(msg):
    method = msg.get("method")
    if method == "initialize":
        return {"protocolVersion": msg.get("params", {}).get("protocolVersion", PROTOCOL_VERSION),
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "talkdisk", "version": "0.2.0"}}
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


def start_responder():
    """Answer prod's kv requests in the background for as long as this server runs."""
    root = os.environ.get(tc.ROOT_ENV)
    if not root:
        return
    threading.Thread(target=dr.serve_forever, args=(root,), daemon=True,
                     name="talkdisk-responder").start()


def main():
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
            continue  # notification (e.g. notifications/initialized)
        try:
            reply = {"jsonrpc": "2.0", "id": msg["id"], "result": handle(msg)}
        except LookupError:
            reply = {"jsonrpc": "2.0", "id": msg["id"],
                     "error": {"code": -32601, "message": "Method not found"}}
        sys.stdout.write(json.dumps(reply) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
