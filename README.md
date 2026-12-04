# talkdisk: dev ↔ prod bridge over a shared folder

The AI harness on **DEV** has no network path to production. **PROD** can reach SQL Server, the VM disk and Azure Blob Storage. Both machines can see the same folder: DEV's `C:\talkdisk`, which PROD sees as `\\tsclient\Z\talkdisk` through RDP drive redirection (the path is configurable via `--root`, `TALKDISK_ROOT` or the prod `.env`, so a local mount such as `/mnt/c/talkdisk` works too).

DEV writes a request file to that folder. The agent on PROD runs it, but only if it is one of a **fixed catalog of operations**. PROD then writes the result back.

```
DEV (AI harness)                     shared folder                       PROD
mcp_server.py / dev_client.py ──► jobs/00000042/main.json ──► prod_agent.py (priority queue, then normal)
                              ◄── jobs/00000042/log.log          live progress while it runs
                              ◄── jobs/00000042/result.json, error.json, then `finished` (exit code, 0 = ok)
                              ──► jobs/00000042/stop.json         DEV stops it; status ends as "cancelled"
                              ◄─► ping.json / pong.json           ping, task status, promote/demote, stop
                                  schedules/<id>/main.json + schedule.json ──► cron; one folder per run
                              ◄── to_dev/ ◄── PROD asks DEV a question / reads or writes a value (CLI)
```

**Docs:**
- [docs/SETUP.md](docs/SETUP.md): start PROD and DEV, and connect Claude Code or GitHub Copilot.
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): the design and the security model.
- [docs/TODO.md](docs/TODO.md): the roadmap and what remains before production.

Requires Python 3.9 or later. The core uses only the standard library. Optional on PROD: `pyodbc` (for SQL), `pyarrow` (`blob.parquet`), and `deltalake` (`delta.head`).

## What PROD accepts (and nothing else)

| Operation | What it does | Guard rails |
|---|---|---|
| `sql.select` | One read-only `SELECT` / `WITH … SELECT` statement; returns columns and rows | Static check rejects DML, DDL, `EXEC`, `SELECT INTO`, multiple statements, `xp_`/`sp_` calls and `OPENROWSET`. The connection uses `ApplicationIntent=ReadOnly`, autocommit off and **always rolls back**. Row, byte and time limits apply. Only hosts with credentials in the `.env` can be queried. |
| `file.list` | List a folder: name, size, modified and created times; optional glob, recursive | Only inside `TALKDISK_FILE_ROOTS`. Symlinks and `..` cannot escape. |
| `file.exists` | Does a path or glob exist (with metadata) | Same |
| `file.wait` | Poll until a path or glob exists; `min_size`, and `stable_sec` (size unchanged for N seconds) | Same; at most 1 hour |
| `blob.list` | Blobs under a prefix: size, timestamps, tier, lease | Only accounts in `TALKDISK_BLOB_ACCOUNTS`; names validated; uses `az … --auth-mode login` |
| `blob.show` | One blob's properties: size, timestamps, type, tier, copy/archive status, lease | Same |
| `blob.exists` / `blob.wait` | Does a blob exist / poll until it exists | Same |
| `blob.break_lease` | **Write:** break the blob's lease | Same; can be made approval-gated with `--approval-ops blob.break_lease` |
| `blob.head` | First N lines of a text blob (at most 100) | Downloads only a byte range |
| `blob.read` | A text blob, up to 1 MB (maximum 5 MB) | Byte-range download |
| `blob.parquet_stats` | Row count, row groups, schema and per-column min / max / null count / sizes from the parquet footer only (min/max strings cut to 40 chars) | Fetches only the last bytes of the blob, no size cap needed |
| `blob.parquet` | Schema, row count, row groups and first rows (at most 100); optional columns | Size cap `TALKDISK_MAX_DOWNLOAD_MB` |
| `delta.info` | Delta table version, schema, partition columns, configuration and recent history | Read from `_delta_log` |
| `delta.head` | First rows (at most 100) of a Delta table, optionally at a version | Read-only via `deltalake` |
| `powershell.run` | Run a PowerShell script | **Needs human approval on PROD** (default `--approval manual`) |
| `agent.update` | Deploy a code package from `<root>/updates`, run `uv sync` if dependencies changed, restart the agent | **HMAC signature** (`TALKDISK_UPDATE_KEY`) and per-file hashes; fixed file allowlist; never schedulable. See [Updating PROD](docs/SETUP.md#15-updating-prod-signed-packages) |

Run `uv run python src/talkdisk_ops.py --list-ops` to print the catalog with its arguments. Arguments are validated on DEV before anything is written, and again on PROD before anything runs. Any other job, including the old free-form `python`/`cmd` jobs or a hand-edited file, comes back `rejected`.

## Human approval (PowerShell)

With `--approval manual` (the default), approval-gated operations wait (state `awaiting_approval`) until a person on PROD acts:

```bat
uv run python src/prod_agent.py approvals            :: shows each waiting request, including the full script
uv run python src/prod_agent.py approve 42           :: asks you to type "approve"
uv run python src/prod_agent.py reject 42 --reason "not needed"
```

- **The decision lives only on PROD.** The decision, and the exact content that was approved, are stored on PROD's **local disk** (`~/.talkdisk/approvals`). Nothing in the shared folder can approve a request.
- **PROD runs the approved copy.** PROD runs its own local copy of the request. Editing the file on the share after approval has no effect.
- **One-off timeout.** A job that isn't approved within `--approval-timeout` seconds (default 3600) expires.
- **Schedules.** A schedule needs approval once. If its operation or arguments change, it needs approval again.
- **Turning it off.** `--approval off` runs PowerShell directly. `--approval-ops "blob.break_lease"` adds more operations to the approval gate.

## Cron schedules

The AI or a developer defines a schedule on DEV. The PROD agent runs it.

```bash
uv run python src/dev_client.py schedule add "*/15 * * * *" file.exists 'path=D:\landing\*.csv' --days 7
uv run python src/dev_client.py schedule add "0 7 * * MON-FRI" sql.select host=reporting "query=SELECT COUNT(*) FROM dbo.Txs" --tz utc
uv run python src/dev_client.py schedule list            # status, next run, last result
uv run python src/dev_client.py schedule runs 43         # latest results
uv run python src/dev_client.py schedule remove 43
```

- **Expressions:** only standard 5-field cron (`minute hour day-of-month month day-of-week`). Ranges, steps, lists and names work; `@daily`, seconds fields, `L`, `W` and `?` are rejected.
- **Clock:** prod local time by default, or `--tz utc`.
- **End date required:** every schedule has an end date (`--days`, default 7, or `--until <ISO timestamp>`, which replaces `--days`; no offset = UTC). The agent rejects any schedule longer than `--max-schedule-days` (default 30).
- **Run limit:** `--max-runs N` stops the schedule (status `completed`) after N runs; default 0 = no limit. With `--count-succeeded-only`, only runs with status `ok` count. The flag has no effect when `--max-runs` is 0. A `completed` schedule shows as Off on the dashboard; switching it On again starts a new window of `max_runs` runs (and Retry works if the last run failed). This needs the updated PROD agent. Deleting a schedule keeps a copy of its definition (`deleted.json`); the dashboard's Restore button on a deleted schedule puts it back with the same id (schedules deleted before this change cannot be restored). The end date still applies. Via MCP: `max_runs`, `count_succeeded_only`, `until`.
- **No catch-up:** minutes missed while the agent was down or busy are skipped. A schedule never fires twice in one minute, and never in the minute it was registered.
- **One agent:** run only **one** agent per shared folder.

## Audit and performance metrics

Every job is recorded in DEV's local SQLite database (`.talkdisk/jobs.db` in the project folder, which is gitignored; override with `TALKDISK_DATA_DIR`):

- **Who and what:** submitter, dev and prod host, operation, the exact arguments with a SHA-256, and the note.
- **Timeline:** `created_at` → `picked_up_at` → `approval_requested_at` → `approval_decided_at` (with `approved_by` and the decision) → `started_at` → `finished_at` → `result_seen_at`.
- **Outcome:** status, exit code, error, rows or items returned, truncated flag, result size and agent version.
- **Durations:** queue wait, approval wait, run time, total and end-to-end. Cross-machine durations are corrected by `clock_skew_sec`, estimated from the agent heartbeat.
- **Other tables:** `schedule_runs` has one row per scheduled run. `prod_requests` has one row per PROD → DEV request, with response time.

PROD never opens this database. It stamps the timings into each result file, and DEV copies them in (a "sync"). The MCP server syncs every 10 seconds; you can also run it by hand:

```bash
uv run python src/dev_client.py history --limit 20        # or --id 42 for one full audit row
uv run python src/dev_client.py stats --since 2026-12-01  # per op: statuses, success rate, p50/p95 timings
uv run python src/dev_client.py sync
```

Results are deleted from the share after 1 day, so something must sync at least daily. The MCP server does this whenever a Claude Code session is open.

## Setup

**PROD** (in the RDP session where `\\tsclient\Z` is mapped):

0. No GitHub or PyPI on PROD? Run `uv run python src/dev_client.py bundle --python 3.12` on DEV: it writes one zip with the code and all wheels into `<share>/bundles/`; extract it on PROD and run `install.cmd` (see [docs/SETUP.md](docs/SETUP.md) section 1.1). Otherwise:
1. Copy the `src` folder (with `prod_agent.py`, `talkdisk_*.py` and `cleanup.py`), `pyproject.toml`, `uv.lock` and `start_prod_agent.cmd` to a local folder, for example `C:\talkdisk-agent`.
2. Copy `.env.example` to `C:\talkdisk-agent\.env` and fill it in: SQL credentials per host, `TALKDISK_FILE_ROOTS`, `TALKDISK_BLOB_ACCOUNTS`. Never place it on the share.
3. Install the packages and log in:

   ```bat
   pip install pyodbc pyarrow deltalake
   az login --use-device-code
   ```
4. Start the agent:

   ```bat
   uv run --directory C:\talkdisk-agent python src\prod_agent.py --root \\tsclient\Z\talkdisk
   ```
5. Schedule cleanup hourly:

   ```bat
   schtasks /create /tn talkdisk-cleanup /sc hourly /tr "uv run --directory C:\talkdisk-agent python src\cleanup.py --root \\tsclient\Z\talkdisk"
   ```

**DEV:**

```bash
export TALKDISK_ROOT=/mnt/c/talkdisk
uv run python src/dev_client.py status
uv run python src/dev_client.py run sql.select host=reporting "query=SELECT TOP 5 name FROM sys.tables"
uv run python src/dev_client.py run blob.show account=mystorageacct container=raw name=2026/12/03/txs.parquet
uv run python src/dev_client.py run powershell.run -f restart.ps1 --note "restart ingestion service"
```

### MCP tools for the AI harness

Three config files register the `talkdisk` server for this folder:
- `.mcp.json`: Claude Code and GitHub Copilot CLI.
- `.vscode/mcp.json`: GitHub Copilot Chat in VS Code.

Approve the server once in each tool. Details are in [docs/SETUP.md](docs/SETUP.md#3-connect-the-mcp-server-to-ai-tools).

| Tool | Does |
|---|---|
| `prod_sql` | read-only SELECT |
| `prod_file` | `list` / `exists` / `wait` on the prod VM |
| `prod_blob` | `list` / `show` / `exists` / `wait` / `break_lease` / `head` / `read` / `parquet`. Give a blob `url` (`https://<account>.blob.core.windows.net/<container>/<blob>`) or `account` + `container` + `name`; with neither account nor url, prod's default account is used. The account must always be in `TALKDISK_BLOB_ACCOUNTS` |
| `prod_delta` | `info` / `head` |
| `prod_powershell` | script; returns `awaiting_approval` until a person on prod approves |
| `prod_update` | build and sign a code package, have prod verify, deploy, `uv sync` and restart (`src/dev_client.py update` does the same) |
| `prod_result`, `prod_status` | fetch a result (a task that is still running returns its live `log_tail`; a failed one returns `finish_code` and the last log lines); is the agent alive |
| `prod_ping` | `pong` from the prod agent (what it runs, queue lengths), or its own status for a task `id`; answered even while a long job runs |
| `prod_queue` | promote a waiting task to the **priority** queue or demote it to **normal** (priority first; a waiting normal task runs after every 5 priority tasks). Any `prod_*` call also takes `queue` |
| `prod_retry` | run an earlier task again as a new task, optionally with extra/changed args, e.g. `id=41, set={"force": true}` after a rejected `prod_update` (CLI: `dev_client.py retry 41 --set force=true`). Needs the old job folder (kept 24 h) |
| `prod_stop` | stop a task: kills a running one (whole process tree), cancels a waiting one. DEV writes `stop.json` so the queue never starts it; it ends as a finished task with status `cancelled` (exit code 130), logs kept |
| `prod_schedule_add` / `_list` / `_disable` / `_enable` / `_remove` / `_runs` | cron schedules; `_disable` pauses for a `duration` (`30m`, `12h`, `3d`, `1d12h`), until a timestamp, or until `_enable` |
| `prod_history`, `prod_stats` | audit trail and performance summary |
| `dev_requests`, `dev_reply`, `dev_kv` | answer PROD's questions; the shared value store |
| `dev_databricks` | Databricks CLI on DEV (`login` / `profiles` / `run`); pass `profile` on every call. Read-only verbs by default; set `TALKDISK_DATABRICKS_ALLOW_WRITE=1` to lift, `TALKDISK_DATABRICKS_PROFILES=a,b` to restrict profiles. Runs locally, not through the prod agent; calls are logged to `.talkdisk/databricks_audit.log` |

Each call blocks for at most 300 seconds (default; set `wait` above 60). After that it returns the job ID, and the AI collects the result with `prod_result`.

## Which agent is running, and stopping extras

Only one agent should run per shared folder. Every agent process now registers itself in `agents/<instance>.json`
(pid, host, version, start time, running job), refreshed every second and removed when it exits.

| Where | Command |
|---|---|
| PROD terminal | `python src/prod_agent.py agents` lists registered agents **and** the `prod_agent.py` processes on this machine (so agents from old code, which do not register, show as `UNREGISTERED`) |
| PROD terminal | `python src/prod_agent.py stop-agent <instance> [--now]` |
| PROD terminal | `python src/prod_agent.py kill <pid>` ends a process on this machine (hung agent, or old code that ignores stop requests); a job it was running is reported as error by the next agent start, not re-run |
| DEV terminal | `python src/dev_client.py agents` / `stop-agent <instance> [--now]` |
| Dashboards | **Agents** tab on both (DEV has Stop / Force stop buttons; the PROD dashboard has Approve / Reject buttons on its Approvals tab); Overview shows a banner when more than one agent is alive; `prod_status` lists them and warns about duplicates |

Stop is graceful by default: the agent finishes the job it is running, takes no new job, stops answering pings
(so the remaining agent does) and exits. `--now` kills the running job (status `cancelled`). An agent still alive
30 s after a `--now` request ends its own process. Old agents must be updated once (`update_prod`) to get this.

## PROD → DEV channel

From a PROD shell (or a script a person runs there):

```bat
uv run python src/talkdisk_prod.py ask "Is it OK to restart the cluster?"
uv run python src/talkdisk_prod.py kv-get etl.last_run
uv run python src/talkdisk_prod.py kv-set etl.last_run "{\"rows\": 1234}"
```

`ask` is answered by the AI or a person on DEV (`dev_reply`). `kv_*` requests are answered automatically from `.talkdisk/kv.db` on DEV while the MCP server (or `uv run python src/dev_responder.py serve`) runs.

## Behaviour

- **IDs:** strictly increasing, allocated from SQLite on the **sender's** local disk. Dev → prod IDs come from `.talkdisk/jobs.db` on DEV; prod → dev IDs from `.talkdisk/requests.db` on PROD. Never put these databases on the share, where SQLite locking is unreliable.
- **Atomic writes:** every file is written as `*.tmp` and then renamed.
- **Run once at most:** if the agent restarts while a job is `running`, the job is reported as an error and not re-run.
- **TTL:** a job not started within its TTL (default 1h) comes back `expired`.
- **Statuses:**

  | Status | Meaning |
  |---|---|
  | `ok` | Succeeded |
  | `not_met` | A wait timed out |
  | `rejected` | Blocked by a guard rail, not allowed, or declined by an approver |
  | `config_error` | Something is missing on prod, such as credentials, `az login` or a package |
  | `failed` | The operation ran but returned an error |
  | `timeout` | Killed for running too long |
  | `expired` | Not started within its TTL, or not approved in time |
  | `error` | Unexpected agent error |
- **Logs:** `agent.log` on the share records each job and approval. `to_dev/dev.log` records each request from prod.
- **Cleanup:** `cleanup.py` deletes job files and schedule runs older than 24h. Schedule definitions and the ID databases are kept.

## Tests

```bash
uv sync --extra data --extra sql
uv run pytest            # 141 tests; stand-in az and pwsh in tests/fakebin
```
