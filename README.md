# talkdisk — dev ↔ prod bridge over a shared folder

The AI harness on DEV writes a job file. The agent on PROD picks it up, runs it, and writes the result back. A running PROD job can also talk back: it can ask DEV a question, or read and update values in a store on DEV. Stdlib only, Python 3.8+.

```
DEV (AI harness)                         shared folder                      PROD (az/databricks/SQL)
dev_client.py / mcp_server.py ──► inbox/00000042.json ──claim──► running/ ──► prod_agent.py runs it
                              ◄── outbox/00000042.json ◄──────── result      └─► done/  (marked as run)

mcp_server.py (dev_reply,     ◄── to_dev/inbox/00000007.json ◄── job code: ask_dev(), kv_get(), kv_set()
  responder thread for kv)    ──► to_dev/outbox/00000007.json ──► answer / value returned to the job
```

| File | Machine | Purpose |
|---|---|---|
| `talkdisk_common.py` | both | layout, atomic writes, ID allocation (SQLite on the sender's local disk) |
| `prod_agent.py` | prod | polls `inbox/`, runs jobs, writes `outbox/`, moves the job to `done/` |
| `talkdisk_prod.py` | prod | used by job code (or as a CLI) to talk back: `ask_dev`, `kv_get`, `kv_set`, `kv_delete`, `kv_list` |
| `cleanup.py` | either | deletes files older than 24h in both directions |
| `dev_client.py` | dev | CLI: `run`, `submit`, `result`, `status` |
| `dev_responder.py` | dev | answers prod's kv requests; CLI `serve`, `list`, `reply`, `kv-list` |
| `mcp_server.py` | dev | all MCP tools, plus a background responder for kv requests |

## Setup

Pick one folder on the DEV C: drive, for example `C:\talkdisk`:
- DEV (WSL) sees it as `/mnt/c/talkdisk`
- PROD sees it as `\\tsclient\Z\talkdisk` (adjust to your mapping)

**PROD:** copy `talkdisk_common.py`, `prod_agent.py`, `talkdisk_prod.py`, and `cleanup.py` to a local folder such as `C:\talkdisk-agent`, then run:

```bat
set SQL_USER=...            & rem secrets stay in PROD env vars only
set SQL_PASSWORD=...
az login --use-device-code
databricks auth login
python C:\talkdisk-agent\prod_agent.py --root \\tsclient\Z\talkdisk
```

To restrict which kinds of job the agent runs, pass `--allow python`. The default allows `python,powershell,cmd`.

**Cleanup:** schedule it on PROD, hourly:

```bat
schtasks /create /tn talkdisk-cleanup /sc hourly ^
  /tr "python C:\talkdisk-agent\cleanup.py --root \\tsclient\Z\talkdisk"
```

**DEV:**

```bash
export TALKDISK_ROOT=/mnt/c/talkdisk
python3 dev_client.py status
python3 dev_client.py run python -c "import pyodbc; print(pyodbc.drivers())"
python3 dev_client.py run cmd -c "az account show --query name"

```

### MCP tools for the AI harness

`.mcp.json` in this folder registers the `talkdisk` server for Claude Code. Approve it once when Claude Code asks, or under `/mcp`. To use it from any folder, register it at user scope instead:

```bash
claude mcp add talkdisk -s user -e TALKDISK_ROOT=/mnt/c/talkdisk -- \
    python3 /home/t/clone/mcp-talking-disk/mcp_server.py
```

| Tool | Does |
|---|---|
| `prod_run(kind, code, timeout?, note?, wait?)` | queue a job and wait up to 240s; if it's still running, returns the job ID |
| `prod_submit(kind, code, timeout?, note?)` | queue a job without waiting; returns the job ID |
| `prod_result(id, wait?)` | fetch the result, or the current state if it isn't done |
| `prod_status()` | whether the prod agent is alive, and how many jobs are queued |
| `dev_requests(job_id?)` | questions prod jobs are waiting on |
| `dev_reply(id, answer, decline?)` | answer a question, or decline it (the prod job then gets an error) |
| `dev_kv(op, key?, value?, prefix?)` | get, set, delete or list values in the store prod jobs use |

If a job asks a question while `prod_run` or `prod_result` is waiting, the call returns at once with `state: "waiting_for_dev"` and the question. Answer it with `dev_reply`, then call `prod_result` again.

## PROD talking back to DEV

Inside a job (the agent puts its folder on `PYTHONPATH` and sets `TALKDISK_ROOT` and `TALKDISK_JOB_ID`):

```python
from talkdisk_prod import ask_dev, kv_get, kv_set, kv_delete, kv_list, DevRequestError

month = ask_dev("Which month should I export?", timeout=600, context={"table": "txs"})
region = kv_get("cfg.region", default="eu-west")
kv_set("etl.last_run", {"rows": 1234, "ok": True})
```

From a PROD shell: `python talkdisk_prod.py ask "..."`, `kv-get KEY`, `kv-set KEY JSON`, `kv-delete KEY`, `kv-list [PREFIX]`.

- **`ask`** waits for the AI or a person on DEV (`dev_reply`, or `python dev_responder.py reply ID "answer"`). If nobody answers within the timeout, `DevRequestError` is raised and the stale question is dropped.
- **`kv_*`** is answered automatically from a SQLite store on DEV (`~/.talkdisk/kv.db`, override with `TALKDISK_KV_DB`). Values are JSON; keys up to 256 characters, values up to 1 MB. Each value records who last changed it (`dev-ai`, or `prod:<host>/<user> job=<id>`).
- **Who answers kv requests:** the MCP server, while a Claude Code session is open. Without one, run `python3 dev_responder.py serve`. If nothing answers, prod gets `DevRequestError` after the timeout (60s default for kv).
- **Request IDs** come from a SQLite file on PROD's local disk (`~/.talkdisk/requests.db`, override with `TALKDISK_PROD_DB`), separate from DEV's job IDs.
- **Audit log:** `to_dev/dev.log` records each request and reply.
- **Keep sensitive data out:** anything prod sends ends up on DEV and in the AI's context, so never send secrets, customer PII or customer financial data this way.

## Behaviour

- **IDs:** zero-padded and strictly increasing, allocated on DEV from a local SQLite DB (`~/.talkdisk/jobs.db`, override with `TALKDISK_DB` or `--db`). Many jobs can be submitted at once: `BEGIN IMMEDIATE` serialises allocation and `AUTOINCREMENT` never reuses an ID. The DB also records each submission (kind, note, user, time). It **must not** live on the shared folder, because SQLite locking is unreliable over SMB/RDP redirection; the client refuses a DB path inside the root. A new or lost DB is seeded from the highest ID still in the folder.
- **Atomic files:** every file is written as `*.tmp` and then renamed, so neither side reads a half-written file.
- **Claiming a job:** PROD renames `inbox/` → `running/`. When the job finishes, PROD writes the result to `outbox/` and moves the job to `done/`. That move is how a job is marked as run.
- **Jobs are run once at most:** if the agent restarts while a job is in `running/`, the job gets an error result and is **not** re-run.
- **TTL (default 1h):** a job that sits in the queue longer than its TTL comes back as `expired` and is not run. A stale command from yesterday will never fire.
- **Result statuses:** `ok`, `failed` (non-zero exit), `timeout`, `rejected` (kind not allowed), `expired`, `error`.
- **Audit log:** `agent.log` records each job's ID, kind, submitter, note, and final status.
- **Liveness:** `agent.heartbeat` is updated on every poll. `status` reports the agent as alive if the heartbeat is less than 30s old.
- **Output cap:** stdout and stderr are each capped at 1M characters.
