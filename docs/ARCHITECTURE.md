# talkdisk architecture

This document describes what talkdisk is, how it works, and why it is built this way. For installation and day-to-day operation, see [SETUP.md](SETUP.md). For open work, see [TODO.md](TODO.md).

## 1. Problem

| | DEV | PROD |
|---|---|---|
| AI coding harness (Claude Code, Copilot) | yes | no |
| SQL Server, Azure, network shares | **no** | yes |
| Tools | — | Python, `az`, Databricks CLI, ODBC driver |

DEV opens an RDP session to PROD and redirects its own `C:` drive. PROD therefore sees DEV's disk at `\\tsclient\Z\`. Both sides can read and write that folder, and it is the only channel between them.

**Goal:** let the AI on DEV look at production data and files in a **controlled, audited** way, with no new network path.

## 2. Design at a glance

```
          DEV                                 shared folder (C:\talkdisk)                         PROD
┌──────────────────────┐                                                               ┌───────────────────────┐
│ Claude Code / Copilot│  MCP (stdio)                                                  │ prod_agent.py         │
│        │             │                                                               │  - polls every 2 s    │
│  mcp_server.py ──────┼─ write ──► jobs/<id>/main.json ──── claim (state.json) ─────► │  - validates (again)  │
│  dev_client.py       │            jobs/<id>/stop.json  (stop: never start / kill)    │  - queues, approval   │
│  (validates first)   │ ◄─ read ── jobs/<id>/log.log, result.json, error.json,        │  - runs talkdisk_ops  │
│                      │            finished (exit code)  ◄───── written last          │    in a subprocess    │
│  jobs.db (SQLite,    │  ping.json ──► ◄── pong.json  (ping, status, queue, stop)     │  - fires schedules    │
│  local: IDs + audit) │  write ──► schedules/<id>/{main,schedule}.json ──► cron ──►   │                       │
│                      │ ◄───────── to_dev/ (questions, kv requests) ◄──────────────── │ talkdisk_prod.py (CLI)│
│  kv.db (local)       │                                                               │ .env (secrets, local) │
└──────────────────────┘                                                               │ approvals/ (local)    │
                                                                                       └───────────────────────┘
```

Every message is a **folder named by its ID** (zero-padded, strictly increasing: `jobs/00000042/`). The request, the live log, the result and later additions all live in that folder, so the protocol can grow without new top-level folders. Each JSON file is written as `*.tmp` and then renamed, so a reader never sees half a file. `finished` is written last and its mere presence means "done"; its content is the exit code (0 succeeded, anything else did not).

## 3. Components

| File | Runs on | Role |
|---|---|---|
| `talkdisk_common.py` | both | Folder layout, atomic JSON writes, ID allocation (SQLite on the sender's local disk), jobs-table schema and migration |
| `talkdisk_ops.py` | both | **The operation catalog**: argument specs and validation (shared by DEV and PROD), plus the implementations |
| `talkdisk_sql.py` | both | SELECT-only validator (DEV and PROD); `.env` loader and SQL Server execution (PROD) |
| `talkdisk_cron.py` | both | 5-field cron parser and next-run calculation, standard library only |
| `prod_agent.py` | PROD | Polling loop, claiming, re-validation, approval gate and CLI, scheduler, recovery, `agent.log` |
| `talkdisk_prod.py` | PROD | CLI and library for the prod → dev channel (`ask`, `kv-*`) |
| `cleanup.py` | either | Deletes job files and schedule runs older than 24h; rotates logs |
| `dev_client.py` | DEV | CLI: run, submit, result, status, schedule, sync, stats, history |
| `mcp_server.py` | DEV | MCP stdio server exposing the tools; background responder and metrics-sync threads |
| `dev_responder.py` | DEV | Answers prod's kv requests automatically, lists and answers `ask` questions; kv store |
| `talkdisk_metrics.py` | DEV | Copies result timings into `jobs.db` (sync); history and stats |

The core uses only the Python standard library and runs on Python 3.9 or later. Optional packages on PROD are `pyodbc`, `pyarrow` and `deltalake`.

## 4. Shared folder layout

```
C:\talkdisk\                       (\\tsclient\Z\talkdisk on PROD)
  jobs/<id>/        main.json      IN   job from DEV
                    stop.json      IN   DEV stops it (never started / killed)
                    state.json     running | awaiting_approval (PROD; the claim)
                    queue.json     priority | normal (PROD, after promote/demote)
                    log.log        OUT  live progress
                    result.json    OUT  result;  error.json  OUT  only if it failed
                    finished       OUT  last; content = exit code (0 = ok)
  schedules/<id>/   main.json schedule.json control.json state.json
                    runs/<minute>/ log.log result.json error.json finished
  ping.json pong.json              DEV <-> PROD single-writer request/answer files
  to_dev/<id>/                     reverse channel (PROD asks DEV), same files, roles swapped
  to_dev/dev.heartbeat, dev.log
  heartbeat/<id>.hb                PROD writes a new file every second (increasing id, never rewritten);
                                   DEV reads the highest id and deletes files older than 5 min
                                   (liveness, clock skew, layout=2). Legacy: agent.heartbeat
  agent.log                        PROD audit log
```

Local-only state, never on the share:

| Where | File | Purpose |
|---|---|---|
| DEV | `.talkdisk/jobs.db` | job and schedule IDs, full audit and timing columns, `schedule_runs`, `prod_requests` |
| DEV | `.talkdisk/kv.db` | the value store that prod reads and writes through requests |
| PROD | `.talkdisk/requests.db` | IDs for prod → dev requests |
| PROD | `.talkdisk/web/` | snapshot (jobs, queue, schedules, agents, log tail) written by the agent every 5 s, plus one detail file per finished job; the PROD dashboard reads only this (falls back to the share if it is older than 30 s) |
| PROD | `~/.talkdisk/approvals/` | approval requests, decisions and the approved content |
| PROD | `C:\talkdisk-agent\.env` | SQL credentials and allowlists |

## 5. Job lifecycle

1. **Submit (DEV).**
   - `validate_job(op, args, prod_config=False)` checks the operation's arguments. This is every rule except the allowlists that only exist in PROD's `.env`.
   - A new ID comes from `jobs.db`. Under `BEGIN IMMEDIATE`, `AUTOINCREMENT` never reuses an ID, and concurrent submitters are serialized. The row stores the audit columns.
   - `jobs/<id>/main.json` is written (atomically). A folder without `main.json` is ignored.
2. **Queue and claim (PROD).**
   - Two queues: **priority** and **normal**, FIFO by id inside each (`main.json` `"queue"`, or `queue.json` after DEV promotes/demotes it).
   - Priority runs first; a waiting normal task runs when the priority queue is empty, or after 5 priority tasks since the last normal one.
   - The agent claims the job by writing `state.json` (`running`) under a lock shared with the ping thread, and records `picked_up_at`.
   - A job that waits longer than its limit (`ttl_sec`, default 6h) finishes as `timeout` and never runs. A job with `stop.json` never starts: it finishes as `cancelled`.
3. **Re-validate (PROD).** A job is `rejected` if any of these hold:
   - the id doesn't match the folder name,
   - the job waited longer than its queue limit,
   - the operation is not in the catalog,
   - the operation is not allowed by `--allow`,
   - its arguments fail validation with the PROD allowlists.
4. **Approval gate (PROD).** If the operation is gated (see §7):
   - The full request is copied to the local approval store.
   - `state.json` becomes `awaiting_approval` (the share copy of `main.json` is display only).
   - The job then waits for a decision or for the approval timeout.
5. **Run (PROD).** `talkdisk_ops.py --job job.json` runs in a subprocess, from a PROD-local temp folder, with a timeout: the job's own `timeout`, default 10 minutes (`--job-timeout`). On timeout the whole process tree is killed and the job finishes as `timeout` (exit code 124).
   - It appends progress to `log.log` while it runs (`az` calls, wait polls, errors), so DEV sees live feedback.
   - Its exit code maps to a status: 0 `ok`, 1 `not_met`, 3 `rejected`, 4 `config_error`, 5 `failed`.
   - Its stdout is parsed into `data` and its stderr into `error`.
   - **Stop:** DEV writes `stop.json` (and pings). A running job's process tree is killed within a second; the job finishes as `cancelled` (exit code 130) with its logs kept.
6. **Finish (PROD).**
   - `error.json` (when it did not succeed) and `result.json` are written with `picked_up_at`, `started_at`, `finished_at`, approval details, host and agent version.
   - **Last of all** the agent writes `finished`, containing the exit code (0 ok, 1 not_met, 3 rejected, 4 config_error, 5 failed/error, 6 expired, 7 agent_error, 124 timeout, 130 cancelled).
   - If the agent itself fails while handling the job (not the operation), it writes `status: agent_error` with `error.json` (type, message, traceback) instead of leaving the job stuck as `running`.
7. **Read and record (DEV).**
   - `get_result` (or the MCP background thread) reads the result and syncs it into `jobs.db` (see §10).
8. **Cleanup.** After 24h, the job's files are deleted from the share. The audit row stays in `jobs.db`.

If the agent crashes mid-run, it reports any job left `running` as an error on restart and **does not run it again**: each job runs at most once.

## 6. The operation catalog

The PROD agent only runs operations defined in `talkdisk_ops.OPS`. The original free-form `python`, `cmd` and `powershell` job kinds were **removed**. A free-form `sql` job would also have made the SELECT-only rule meaningless, because job code could open its own connection.

Each operation declares typed arguments with checks:
- required or optional, with a default,
- a range (for example `lines` ≤ 100 and waits ≤ 1h),
- name formats,
- a check against an allowlist.

Unknown arguments are rejected.

| Area | Operations | Notes |
|---|---|---|
| SQL | `sql.select` | §8 |
| VM files | `file.list`, `file.exists`, `file.wait` | Only under `TALKDISK_FILE_ROOTS`; real paths are resolved, so `..` and symlinks can't escape; globs allowed; `wait` supports `min_size` and `stable_sec` (size and mtime unchanged) |
| Blob | `blob.list`, `blob.show`, `blob.exists`, `blob.wait`, `blob.break_lease`, `blob.head`, `blob.read`, `blob.parquet`, `blob.parquet_stats` | Run through `az storage blob … --auth-mode login --only-show-errors`; only accounts in `TALKDISK_BLOB_ACCOUNTS` (also when the account comes from a `url`, which may not carry a SAS token or query string; with no url/account, `TALKDISK_BLOB_DEFAULT_ACCOUNT`, or the single listed account, is used; likewise `TALKDISK_BLOB_DEFAULT_CONTAINER` for a missing container); account and container names validated against Azure's rules; blob names and prefixes reject `& < > ^ % " \`` and control characters, because `az` on Windows is `az.cmd`, which goes through cmd.exe. `\|` is allowed in blob names (real exports use it) only because on Windows `_az()` always double-quotes any argument containing one; reads use byte ranges; `blob.parquet` downloads up to `TALKDISK_MAX_DOWNLOAD_MB` and reads with pyarrow; `blob.parquet_stats` byte-range-reads only the footer (last 64 KB, more if the footer is larger) |
| Delta | `delta.info`, `delta.head` | `info` reads `_delta_log/*.json` (version, schema, partitions, configuration, history), falling back to the latest checkpoint when pyarrow is available; `head` uses `deltalake` with `use_azure_cli` credentials |
| Script | `powershell.run` | The only free-form operation; approval-gated (§7) |

`blob.break_lease` and `powershell.run` are flagged `write`; everything else is read-only.

## 7. Human approval

With `--approval manual`, which is the default, these operations need approval:
- operations flagged `approval` in the catalog (`powershell.run`),
- any operation matching `--approval-ops` (for example `blob.break_lease`).

Design rules, and the reason for each:

| Rule | Why |
|---|---|
| Decisions are stored in `~/.talkdisk/approvals` on **PROD's local disk**; the agent refuses an approval folder inside the share | Anything that can write to the share (DEV, malware on DEV) must not be able to approve its own request |
| PROD runs **its local copy** of the request, and the decision is bound to a SHA-256 of `{op, args}` | Editing `jobs/<id>/main.json` on the share after approval has no effect |
| `approve` shows the full script and asks you to type `approve`; non-interactive approval needs `--yes` | A deliberate human act, not a reflex |
| A schedule is approved once by content hash; any edit resets it to `awaiting_approval` | A scheduled script can't be swapped after review |
| One-off requests expire after `--approval-timeout` (1h) | Stale requests don't run hours later |
| Approver, time and decision go into the result, `agent.log` and `jobs.db` | Audit |

`--approval off` turns the gate off, which is not recommended.

## 8. SQL guard rails (`sql.select`)

There are four layers. The database login's permissions are the real boundary; the other three are defence in depth.

1. **Static check** (`validate_select`):
   - Comments are removed, including nested `/* */`.
   - String literals (with `''` escapes), `[identifiers]` and `"identifiers"` are masked.
   - The query must be **one statement** starting with `SELECT` or `WITH`.
   - It is rejected if any blocked word appears: DML, `INTO`, DDL, DCL, `EXEC`/`EXECUTE`, `OPENROWSET`/`OPENQUERY`/`OPENDATASOURCE`, `DECLARE`, `SET`, `USE`, `GO`, `WAITFOR`, transaction keywords, `DBCC`, `BACKUP`, `RESTORE`, `SHUTDOWN`, `KILL`, `ENABLE`/`DISABLE`, `RECEIVE`/`SEND`, `xp_*`/`sp_*`, or `NEXT VALUE FOR`.
   - T-SQL doesn't need `;` between statements: `SELECT 1 DELETE FROM t` is two statements. So the word scan, not the `;` check, is what stops this.
   - Common column names such as `Open`, `Close` and `FETCH` (used for paging) are deliberately allowed.
2. **Connection settings:**
   - `ApplicationIntent=ReadOnly` (routes to a readable secondary where one exists).
   - `Encrypt=yes`.
   - Autocommit off, and **always `ROLLBACK`** at the end, never commit.
3. **Limits:** `max_rows`, a ~900 KB cap on the result size, a query timeout and a 15 s login timeout.
4. **Credentials:**
   - Each host has its own `SQL_<HOSTKEY>_*` variables in PROD's `.env`. A host without credentials can't be queried, so the `.env` is also the allowlist.
   - `_SERVER` and `_PORT` allow aliases.
   - The connection string is never logged or echoed in errors.
   - The login should have `db_datareader` only.

The validator runs on DEV first, so a mistake fails fast without a round trip, and again on PROD as the binding check.

Tests cover 15 allowed and 37 blocked queries, including bypass attempts.

## 9. Cron schedules

- **Definition.** DEV writes `schedules/<id>/main.json` (`{op, args, …}`, what to run; editing it needs re-approval) and then `schedules/<id>/schedule.json` (`{cron, tz, until, max_runs, count_succeeded_only}`, when to run; written last = the commit). The ID comes from the same sequence as jobs.
- **Syntax.** Only **5-field cron** is accepted (`talkdisk_cron`): `*`, values, ranges, steps, lists, month and day names, Sunday as 0 or 7, and Vixie-style day-of-month **or** day-of-week matching. `@macros`, seconds fields, `L`, `W`, `#`, `?` and expressions that never fire (such as Feb 30) are rejected on both sides.
- **Run limit.** `max_runs` > 0 ends the schedule (state `completed`) once that many runs have finished; with `count_succeeded_only` only `ok` runs count (`succeeded_count` in the state). 0 = no limit.
- **End date.** Every schedule has an `until`. The agent rejects schedules that last longer than `--max-schedule-days` (30).
- **Each poll, the agent:**
  - validates each schedule (re-checked whenever the file's mtime changes),
  - fires it when the current minute matches,
  - never fires twice in one minute, and never in the minute it was registered,
  - records `last_fired_minute` **before** running, so a crash can't cause a double run.
- **No catch-up.** Missed minutes (agent down or busy) are skipped.
- **Results.** Each run gets a folder `schedules/<id>/runs/<minute>/` with `log.log`, `result.json`, `error.json` and `finished`, like a job. Status is kept in `schedules/<id>/state.json` (with `last_error` if the agent failed on this schedule): `active`, `disabled`, `awaiting_approval`, `rejected`, `expired` or `removed`.
- **Pausing.** DEV writes `schedules/<id>/control.json` (`{disabled, until, set_by, reason}`); deleting it re-enables. While a pause is active the state is `disabled` and nothing fires; a timed pause (`until`) ends by itself. Runs missed during a pause are skipped, never caught up. A pause needs no approval and does not change the definition, so an approved schedule stays approved. An unreadable switch file fails safe (stays paused). The schedule's own `until` end date still applies.
- **Removal.** DEV deletes the definition file (and its pause switch). Cleanup never deletes schedule definitions by age.
- **One agent only.** Run only one agent per folder; two agents would both fire.

## 10. Audit and performance metrics

`jobs.db` on DEV holds one row per job or schedule:

| Group | Columns |
|---|---|
| Who and what | `kind` (operation), `entry_type`, `note`, `submitted_by`, `dev_host`, `args_json`, `args_sha256`, `timeout_sec`, `ttl_sec`, `cron` |
| Timeline | `created_at` (DEV clock) → `picked_up_at` → `approval_requested_at` → `approval_decided_at` → `started_at` → `finished_at` (PROD clock) → `result_seen_at` (DEV clock) |
| Approval | `approval_decision`, `approved_by` |
| Outcome | `status`, `exit_code`, `error`, `result_rows`, `result_truncated`, `result_bytes`, `prod_host`, `agent_version` |
| Durations | `queue_wait_sec`, `approval_wait_sec`, `run_sec`, `total_sec`, `end_to_end_sec`, `clock_skew_sec` |

Two more tables:
- `schedule_runs`: one row per scheduled run.
- `prod_requests`: one row per prod → dev request, with `response_sec`.

**How the data gets there.**
- PROD never opens the database. It stamps the times into the result files.
- `talkdisk_metrics.sync()` copies them in. It runs every 10 s inside the MCP server, after each result is read, and through `src/dev_client.py sync`.
- New columns are added automatically to existing databases.

**Clock skew.**
- Durations that span both machines are corrected by `clock_skew_sec`, which is PROD's clock minus DEV's.
- The skew is estimated from the latest `heartbeat/<id>.hb`: the time written inside the file is PROD's clock, while the file's modification time comes from the disk it lives on, which is DEV's.
- Accuracy is about ±1–2 s.

**Reports.**
- `src/dev_client.py stats` (or the `prod_stats` tool) shows, per operation: counts by status, success rate, and p50/p95 of queue wait, approval wait, run time and total time.
- `src/dev_client.py history` (or `prod_history`) shows the audit rows.

## 11. PROD → DEV channel

`to_dev/` mirrors the main channel with roles swapped. PROD numbers its requests from its own local `requests.db`.

| Request | Answered by |
|---|---|
| `ask` | the AI (`dev_requests` / `dev_reply`) or a person (`dev_responder.py reply`) |
| `kv_get`, `kv_set`, `kv_delete`, `kv_list` | the DEV responder automatically, from `kv.db` (JSON values, keys ≤ 256 characters, values ≤ 1 MB, `updated_by` recorded) |

Catalog jobs can't run custom code, so today this channel is used from a **PROD shell** (`python src/talkdisk_prod.py ask "…"`), by people or by scripts they run there.

## 12. MCP server

`mcp_server.py` implements the MCP stdio protocol (`initialize`, `tools/list`, `tools/call`, `ping`) with only the standard library.

- **Tools:**
  - `prod_sql`, `prod_file`, `prod_blob`, `prod_delta`, `prod_powershell`
  - `prod_result`, `prod_status`
  - `prod_schedule_add`, `prod_schedule_list`, `prod_schedule_disable`, `prod_schedule_enable`, `prod_schedule_remove`, `prod_schedule_runs`
  - `prod_history`, `prod_stats`
  - `dev_requests`, `dev_reply`, `dev_kv`
  - `dev_databricks` (local Databricks CLI per profile; see `talkdisk_databricks.py` for guard rails)
- **Calls block for at most 300 s,** so they stay under the clients' tool-call timeouts. After that, the tool returns the job ID; the AI then calls `prod_result`.
- **Early return:** a call returns immediately with `state: awaiting_approval` when a job needs approval. It returns `waiting_for_dev` when a job is waiting on a question.
- **Background threads:** one answers kv requests, the other syncs metrics.

## 13. Security model

| Threat | Mitigation | Remaining gap |
|---|---|---|
| AI or DEV runs arbitrary code on PROD | Fixed catalog; free-form kinds removed; only `powershell.run` remains, and it is approval-gated | `--approval off` disables the gate |
| Data modification through SQL | SELECT-only validator, read-only intent, rollback, `db_datareader` login | The validator is defence in depth; **the login's permissions are the boundary** |
| Path traversal on the VM | Allowlisted roots; resolved real paths; no `..` in globs | — |
| Command injection through `az.cmd` | Strict name validation; argument lists, never a shell; `\|` allowed in blob names only with forced quoting for cmd.exe | Not yet tested on real Windows (TODO) |
| DEV or the share swaps the code on PROD | `agent.update` accepts only packages signed with `TALKDISK_UPDATE_KEY` (HMAC-SHA256), checks every file hash, a fixed file allowlist, compile, and refuses older packages (replay). Not schedulable. Optionally also approval-gated (`--approval-ops agent.update`) | A shared secret: whoever holds the key (DEV, PROD) can sign. Anyone with DEV access and the key can ship code to PROD. No rollback yet |
| Self-approval or script swap | Prod-local decisions; local copy executed; hash binding | — |
| Forged job files on the share | Re-validation on PROD; allowlists | Any process on DEV can still *request* catalog operations. **HMAC signing is a P0 TODO** |
| Secrets leaking to DEV | Credentials only in PROD's `.env`; never in job files; connection string never echoed | — |
| Customer PII or financial data reaching DEV and the AI | Row, line and size caps; tool descriptions warn | **No redaction yet (P0 TODO)** |
| Tampering with the audit trail | `jobs.db` on DEV; `agent.log` | `agent.log` sits on the share and can be edited from DEV. A prod-local append-only log is a TODO |
| Runaway jobs | Timeouts per operation and per job; wait caps; schedule end dates | Jobs run one at a time, so a long job delays others |

## 14. Decisions and alternatives

| Decision | Alternatives considered | Reason |
|---|---|---|
| Files on the RDP-redirected drive as the transport | Network APIs, queues | The only channel allowed between the machines |
| ID databases on each **sender's local** disk | SQLite on the share; a counter file with a lock file | SQLite locking is unreliable over SMB/RDP redirection and WSL `/mnt/c`. Only the sender allocates its own IDs |
| No WAL mode | WAL | Switching a new database to WAL can raise "locked" under concurrent first use. Rollback journal plus `BEGIN IMMEDIATE` is enough (tested with 100 concurrent submitters) |
| Fixed catalog, re-validated on PROD | Free-form code with an allowlist | Reviewable, auditable and enforceable; makes SELECT-only binding |
| Subprocess per operation | In-process execution | A hung driver or `az` call can't freeze the agent; hard timeout |
| `az` CLI for Blob | Azure SDK for Python | Already installed and logged in on PROD; no new packages or credentials |
| Standard library only for the core | `mcp` SDK, python-dotenv, croniter | PROD may not allow installing packages; fewer supply-chain dependencies |
| Hand-written stdio MCP server | Official MCP SDK | Same reason; the protocol surface needed is small |
| Approvals on PROD's local disk | Approval files on the share | DEV must not be able to approve |
| Metrics synced from result files | PROD writing to `jobs.db` | Avoids SQLite over the share; PROD stays write-only to the share |

## 15. Testing

`uv run pytest` runs 141 tests in about 30 s. Python 3.9 compatibility was checked with `uv run --python 3.9`.

| File | Covers |
|---|---|
| `test_sql.py` | Validator (allowed and blocked lists), `.env` parsing, `run_select` with a stand-in pyodbc driver: read-only behaviour, rollback, limits, aliases, no secret leaks |
| `test_cron.py` | Next-run calculation and rejections |
| `test_ops.py` | Every operation: allowlists, escapes, injection characters, waits, leases, head and read, parquet (real pyarrow), Delta (real deltalake table) |
| `test_agent.py` | The real agent process: catalog-only, re-validation of tampered files, `--allow`, approval (including swapped-script and forged-decision attempts), reject, `--approval off`, schedules with a controlled clock, re-approval after an edit |
| `test_metrics.py` | Lifecycle timestamps, approval timing, schedule runs, prod requests, migrating an old database, clock-skew correction, stats |
| `test_mcp.py` | The real stdio server: tool list, tools going through the agent, `awaiting_approval`, schedule tools |
| `test_reverse_channel.py` | kv round trip, ask and answer, timeouts |

`tests/fakebin/az` and `tests/fakebin/pwsh` stand in for Azure and PowerShell; blobs are served from a temporary folder. **Nothing has been tested on real Windows, Azure or SQL Server yet.** That is the first TODO.

## 16. History of this build

1. **File bridge.** Free-form python/cmd/powershell jobs; inbox/outbox/done; an increasing ID counter; cleanup; a CLI.
2. **MCP server and `.mcp.json`.** Calls capped at 300 s.
3. **ID counter moved to SQLite** on DEV's local disk. A WAL race found by the 100-submitter test was fixed.
4. **PROD → DEV channel:** `ask` and the kv store.
5. **`features.md` recommendations.** Now tracked in [TODO.md](TODO.md).
6. **`sql.select`** with its guard rails and the `.env` loader.
7. **Cron schedules.**
8. **Catalog-only agent:** SQL, VM files, Blob and Delta; free-form kinds removed.
9. **`powershell.run`** behind human approval on PROD.
10. **Audit and performance metrics** in `jobs.db`.
11. **Test suite, uv project setup, documentation.**
