# talkdisk roadmap and TODOs

Each item is tagged with a priority, an area and a rough effort (S = hours, M = 1–2 days, L = several days).

- **P0:** must be done before the bridge is used against **real production**. These are security, compliance or correctness items.
- **P1:** reliability. These matter once people depend on the bridge daily.
- **P2:** usability and quality of life.

Done items are listed at the end, with where each now lives.

---

## P0: before real production

### Validation on real infrastructure
- [ ] **Run the whole flow on the real DEV/PROD pair** (M). The tests use stand-ins for `az`, `pwsh` and pyodbc on Linux. Check:
  - `os.replace` atomicity and rename semantics over `\\tsclient` (RDP drive redirection)
  - `az.cmd` argument quoting on Windows, using blob names with spaces, `(`, `)`, `,`, `|` (forced quoting in `_win_cmdline`, only unit-tested on Linux) and non-ASCII characters
  - `powershell.exe` versus `pwsh`, UTF-8 output, and ExecutionPolicy under the agent account
  - ODBC Driver 18 encryption and certificates against each SQL host (`TRUST_CERT`)
  - `st_ctime` as the creation time on NTFS; globs on UNC and drive paths; `TALKDISK_FILE_ROOTS` with `;`
  - `delta.head` through `deltalake` with `use_azure_cli` on PROD
  - `delta.info` on a table that has checkpoints (only the JSON-log path has been tested)
- [ ] **Run the test suite on Windows** (S): `uv run pytest` on a Windows box. The fake `az` and `pwsh` need `.cmd` shims there.

### Security and compliance
- [ ] **InfoSec review and sign-off** (S, process). Bring [ARCHITECTURE.md](ARCHITECTURE.md) §13. Record the approval reference.
- [ ] **Signed jobs (HMAC-SHA256)** (S).
  - **Today:** any process on DEV that can write `C:\talkdisk\jobs` can request catalog operations.
  - **Change:** keep a shared key on the local disk of both machines (never on the share). Sign `{id, op, args, created_at}`, and have PROD reject anything unsigned. Do the same for `schedules/` and `to_dev/`.
- [ ] **Output redaction (DLP)** (M).
  - **Before writing a result:** mask card numbers (with a Luhn check), IBANs, emails, phone numbers and secret patterns (keys, tokens, connection strings).
  - **Also cover:** `blob.head`, `blob.read`, `sql.select` rows, `delta.head` and `to_dev` payloads.
  - **Logging and policy:** log the category matched, never the value. Optionally block a result instead of masking it.
  - **Why:** OR Tech policy forbids customer PII or financial data reaching DEV or the AI.
- [ ] **Tamper-proof audit log on PROD** (S).
  - **Today:** `agent.log` is on the share, so DEV can edit it.
  - **Change:** write an append-only log on PROD's local disk (and optionally the Windows Event Log or a SIEM). Include the SHA-256 of the arguments and the approver.
- [ ] **Least-privilege identities** (S, ops).
  - **Accounts:** a dedicated agent account; SQL logins with `db_datareader` only; Azure `Storage Blob Data Reader` (plus the lease permission only if `blob.break_lease` is kept).
  - **Documentation:** record the grants and their owners in Confluence.
- [ ] **Kill switch** (S). If a `STOP` file exists (on the share or PROD-local), the agent stops accepting work but keeps its heartbeat and reports `paused`. Add `prod_agent.py pause` / `resume`, and show the state in `prod_status`.
- [ ] **Approval hardening** (S).
  - Optional rule that the approver must differ from the submitter.
  - Optional two-person approval for `powershell.run`.
  - Show `note` and a diff when a schedule's script changes.
- [ ] **Decide on `blob.break_lease`** (S, decision): keep it ungated, gate it with `--approval-ops blob.break_lease` (recommended), or remove it.
- [ ] **Retention policy for `jobs.db`** (S, decision): how long audit rows must be kept under OR Tech policy, plus backup and export.
- [ ] **Confluence runbook** (S): setup, approval duty, incident steps (kill switch, revoking `az login`, rotating SQL passwords).

---

## P1: reliability

- [ ] **RDP disconnects break the bridge** (M).
  - **The problem:** `\\tsclient\Z` exists only while the RDP session is connected, and only inside that session.
  - **Changes:** report a distinct `share_unavailable` state; back off and retry; make `prod_status` say "PROD agent cannot see the share" when the heartbeat goes stale.
  - **Long term:** move to a proper SMB share or a storage-account queue, if networking policy allows.
- [ ] **Parallel workers** (S). Add `--workers N`; claiming by rename already keeps each job single-run. Add per-operation concurrency limits (for example `sql.select=2`) so the bridge can't overload a database. Today one long `file.wait` blocks every other job.
- [ ] **Recovery for the DEV responder** (S): on start, report anything left `running` in `to_dev/<id>/state.json` as an error, the way the agent already does for jobs.
- [ ] **Safer cleanup** (S): don't delete the folder of a task the agent is still working on (`state.json` running / awaiting_approval, check the heartbeat), and handle a vanished folder cleanly.
- [ ] **Validate the id-folder protocol on the real RDP share** (M): atomic `os.replace` of `main.json`/`finished`, appending to `log.log` from PROD while DEV reads it, `taskkill /T` on real `az.cmd` / `pwsh` trees, and `ping.json`/`pong.json` latency over `\\tsclient`.
- [ ] **Metrics sync without an AI session** (S): ship the DEV cron or systemd timer from SETUP §2 as a script; warn in `stats` if results were cleaned before they were synced.
- [ ] **Clock-skew warning** (S): `prod_status` reports `clock_skew_sec` and warns above 60 s.
- [ ] **Agent health metrics** (S): poll-loop latency, queue depth over time and error counts, written to `agent.heartbeat` as JSON.

---

## P2: usability

- [ ] **`file.head`** (S): first N lines of a text file on the VM. Asked about as "…" but not built; decide whether reading VM files is wanted.
- [ ] **Large results as files** (M). Write `files/<id>/out/` artifacts (CSV or Parquet export of `sql.select` or `delta.head`), list them with size and hash, and fetch them on DEV. Cap them and run them through DLP.
- [ ] **Compressed text blobs** (S): support `.gz` in `blob.head` and `blob.read`.
- [ ] **More Delta features** (S): `delta.history` with paging, `delta.files` (active file count and size), and time travel by timestamp.
- [ ] **`sql.select` extras** (S): `sql.schema` (list tables and columns using `INFORMATION_SCHEMA` / `sys.*`), and a dry-run `SET SHOWPLAN_XML`-style cost check if allowed.
- [ ] **KV improvements** (S): compare-and-set (`expect_version`), TTL per key, and namespaces with per-namespace write rights (for example prod may only write `prod.*`).
- [ ] **Notify DEV when prod is waiting** (S): a desktop notification when a question arrives. Posting to Slack or Teams needs separate approval, because it would carry prod data.
- [ ] **Dashboard** (M): a small local HTML page or a published dashboard from `jobs.db` (success rate, p95 run time per operation, approval wait).
- [ ] **Packaging** (S): console entry points (`talkdisk-agent`, `talkdisk-client`, `talkdisk-mcp`) and a one-folder PROD bundle; remove the empty `main.py`.
- [ ] **CI** (S): GitHub Actions running `uv run pytest` on Linux and Windows, with Python 3.9 and the latest version.
- [ ] **Interactive `.vscode/mcp.json` inputs** (S): use `${input:...}` for the paths instead of hard-coded `/home/t/...`. Note that Copilot agents skip servers that need interactive input.

---

## Known limitations (current behaviour)

- **One job at a time.** Jobs run sequentially and schedules share the same loop, so a long wait delays other work.
- **Missed schedule minutes are skipped,** not caught up.
- **One agent per shared folder.** Two agents would double-fire schedules.
- **Prod → dev is CLI-only.** Catalog jobs can't call `ask_dev` because they run no custom code.
- **`delta.info` and checkpoints.** It reads metadata from checkpoints only when pyarrow is installed; without it, the schema of a heavily checkpointed table may be missing.
- **The DEV validator skips PROD-only allowlists.** It can't check `TALKDISK_FILE_ROOTS` or `TALKDISK_BLOB_ACCOUNTS`; PROD re-checks them, so a disallowed request only fails after the round trip.
- **Clock-skew estimates are approximate** (±1–2 s), so cross-machine durations are too.

---

## Done (for reference)

| Item | Where |
|---|---|
| File bridge with increasing IDs, run-once marking, 1-day cleanup | `talkdisk_common.py`, `prod_agent.py`, `cleanup.py` |
| SQLite IDs on the sender's local disk; safe under concurrency | `talkdisk_common.next_id` |
| MCP server and Claude Code / Copilot configs | `mcp_server.py`, `.mcp.json`, `.vscode/mcp.json` |
| PROD → DEV channel (`ask`, kv) | `talkdisk_prod.py`, `dev_responder.py` |
| Operation catalog instead of free-form code (was features.md #2) | `talkdisk_ops.py` |
| Human approval gate (was #3) | `prod_agent.py` (`Approvals`) |
| First-class SQL with guard rails (was #17) | `talkdisk_sql.py` |
| Structured results (was #18) | `data` / `error` fields in results |
| Job history and stats (was #21) | `talkdisk_metrics.py` |
| Cron schedules | `talkdisk_cron.py`, `prod_agent.py` |
| Tests and uv project setup (part of #22) | `tests/`, `pyproject.toml` |
