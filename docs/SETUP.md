# Setup and operation

This guide covers how to install talkdisk, start it on both machines, and connect it to Claude Code and GitHub Copilot.

The two machines:

- **DEV:** has the AI harness. It runs Windows, with WSL in our setup.
- **PROD:** has network access to SQL Server, the VM disk and Azure. You reach it over RDP from DEV, with DEV's drive redirected.

Both see one folder: **DEV `C:\talkdisk`**, which WSL sees as `/mnt/c/talkdisk` and PROD sees as `\\tsclient\Z\talkdisk`. If your drive mapping differs, change the paths throughout this guide. On PROD the path is configurable: pass `--root`, set `TALKDISK_ROOT`, or put `TALKDISK_ROOT=...` in the prod `.env` (e.g. `\\tsclient\Z\talkdisk` over RDP, or a local path such as `/mnt/c/talkdisk` or `C:\talkdisk` when both sides run on one machine). Order of precedence: `--root`, environment variable, `.env`; `start_prod_agent.cmd` falls back to `\\tsclient\Z\talkdisk`.

> Before connecting the bridge to real production, get InfoSec approval and complete the P0 items in [TODO.md](TODO.md). The bridge lets an AI on DEV act on PROD.

---

## 1. PROD: install and start the agent

### 1.1 One-time install

**PROD with no GitHub or PyPI: use the offline bundle.** On DEV (needs `uv` and internet there only):

```bash
uv run python src/dev_client.py bundle --python 3.12 --platform win_amd64     # -> <share>/bundles/talkdisk-bundle-<version>-cp312-win_amd64.zip
```

`--python` must be PROD's Python minor version (`python --version` on PROD), because pyarrow and pyodbc wheels are built per version. The bundle (about 90 MB) holds the code, every wheel the prod extras need, and an `install.cmd`. On PROD: extract it from `\\tsclient\Z\talkdisk\bundles`, compare `Get-FileHash <zip> -Algorithm SHA256` with the hash DEV printed, run `install.cmd` (creates `.venv`, installs only from `wheels\`, no network), copy `.env.example` to `.env` and fill it in, then run `start_prod_agent.cmd`. The steps below are the manual alternative; skip them if you used the bundle. `agent.update` later ships code only: a change to `pyproject.toml` or `uv.lock` still needs `uv sync` to reach PyPI or a mirror, otherwise build and install a new bundle.

1. Copy these files from the repo to a **local** folder on PROD, for example `C:\talkdisk-agent`, keeping the `src` folder:

   ```
   src\prod_agent.py  src\talkdisk_common.py  src\talkdisk_ops.py  src\talkdisk_sql.py
   src\talkdisk_cron.py  src\talkdisk_prod.py  src\talkdisk_update.py  src\cleanup.py
   pyproject.toml  uv.lock  start_prod_agent.cmd  .env.example
   ```

   The code lives in `src\`; `.env`, `pyproject.toml`, `uv.lock` and the launcher stay in the project folder next to it.
   Moving from the old flat layout: delete the old `*.py` files that sit next to `.env`, so nothing stale can be imported.

2. Install Python 3.9 or later, then the packages:

   ```bat
   pip install pyodbc pyarrow deltalake
   ```
   - `pyodbc` is needed for `sql.select`. You also need the Microsoft "ODBC Driver 18 for SQL Server" (17 also works).
   - `pyarrow` is needed for `blob.parquet`.
   - `deltalake` is needed for `delta.head`. `delta.info` works without it.

3. Create the secrets file. **Keep it on PROD's local disk only, never on the share.**

   ```bat
   cd C:\talkdisk-agent
   copy .env.example .env
   notepad .env
   ```
   Fill in:
   - **SQL credentials, per host:** `SQL_<HOSTKEY>_USER` and `SQL_<HOSTKEY>_PASSWORD`. Use a login with **db_datareader only**.
   - **`TALKDISK_FILE_ROOTS`:** the folders that the file operations may look at, separated by `;`, or `*` to allow every folder.
   - **`TALKDISK_BLOB_ACCOUNTS`:** the storage accounts that the blob and delta operations may use, or `*` to allow every account.

4. Log in to Azure. The blob operations use this identity (`--auth-mode login`); it needs a data-reader role on the storage account (Storage Blob Data Reader), plus lease rights if you use `blob.break_lease`.

   ```bat
   az login --use-device-code
   ```

5. Check the setup:

   ```bat
   uv run python src/talkdisk_ops.py --list-ops
   uv run python src/talkdisk_sql.py --list-hosts
   uv run python src/talkdisk_sql.py --host <host> --format table "SELECT TOP 1 name FROM sys.tables"
   uv run python src/talkdisk_ops.py --op file.list --args "{\"path\": \"D:\\\\landing\"}"
   ```

### 1.2 Start the agent

Run it **inside the RDP session** that has drive Z redirected. `\\tsclient` only exists in that session.

```bat
cd C:\talkdisk-agent
start_prod_agent.cmd
```

Useful options (pass them to `start_prod_agent.cmd` or `prod_agent.py`):

| Option | Default | Meaning |
|---|---|---|
| `--allow "sql.*,file.*"` | `*` | Only accept these operations |
| `--approval manual` / `off` | `manual` | PowerShell (and `--approval-ops`) waits for a person on PROD |
| `--approval-ops "blob.break_lease"` | none | Extra operations that need approval |
| `--approval-timeout 3600` | 3600 | Expire unapproved one-off jobs after this many seconds |
| `--no-schedules` | off | Ignore cron schedules |
| `--max-schedule-days 30` | 30 | Reject schedules that run longer than this |
| `--interval 2` | 2 | Seconds between polls of the shared folder |
| `--job-timeout 600` | 600 | Kill a running job (whole process tree) after this many seconds unless the job sets its own `timeout`; it finishes as `timeout` (exit code 124) |
| `--queue-timeout 21600` | 21600 (6h) | A job still waiting in a queue after this long (or its own `ttl_sec`) finishes as `timeout` without running |

To start it automatically at logon, use a task that runs only while you are logged on, so it sees `\\tsclient`:

```bat
schtasks /create /tn talkdisk-agent /sc onlogon /it /tr "C:\talkdisk-agent\start_prod_agent.cmd"
```

To stop the agent, press Ctrl+C in its window, or end the task. Pending jobs stay in the folder.

### 1.3 Approve PowerShell jobs

In manual mode, PowerShell jobs and schedules wait for approval. In a second terminal on PROD:

```bat
cd C:\talkdisk-agent
uv run python src/prod_agent.py approvals                     :: list waiting requests with the full script
uv run python src/prod_agent.py approve 42                    :: review, then type "approve"
uv run python src/prod_agent.py reject 42 --reason "why"
```

Approvals live in `%USERPROFILE%\.talkdisk\approvals`, on PROD's disk only.

### 1.5 Updating PROD (signed packages)

After a one-time manual setup, DEV can ship new code to PROD: DEV builds a **signed package**, PROD verifies it, copies the files over its own, runs `uv sync` if `pyproject.toml` or `uv.lock` changed, and restarts itself.

One-time setup (by hand, because the running agent does not have this yet):
1. Generate a key: `python -c "import secrets; print(secrets.token_hex(32))"`. Put the **same** `TALKDISK_UPDATE_KEY=...` in the `.env` of DEV and PROD. Never put it on the shared folder, in git or in chat.
2. Copy the current code, including the new `start_prod_agent.cmd`, to PROD. The launcher now restarts the agent when it exits with code 75.
3. Install `uv` on PROD (`uv sync` is only needed when dependencies change). Defaults to `uv sync --frozen --extra data --extra sql`; override with `TALKDISK_UV_SYNC_ARGS`. Start the agent with `start_prod_agent.cmd`; it uses `.venv\Scripts\python.exe` when that exists.

Each update after that, on DEV:

```bash
uv run python src/dev_client.py update          # or the MCP tool prod_update
```

What PROD checks, and refuses on any failure: the HMAC signature of the manifest (constant-time), the SHA-256 of every file, that every file path is safe (`talkdisk_update.shippable`: relative, no `..`, never `.env`, `*.db`, `.git`/`.venv`/`.claude`, `start_prod_agent.cmd`). A package holds every workspace file git does not ignore (`src/`, `scripts/`, `tests/`, `docs/`, ...); files deleted on DEV are not deleted on PROD, that the Python files compile, and that the package is not older than the installed one (`--force` overrides). On a failure nothing on PROD changes. If `uv sync` fails, the code is left untouched and `pyproject.toml`/`uv.lock` are put back. The job result is written before the restart; check `prod_status` for the new `agent_version`.

Not in the package: `.env`, credentials, `start_prod_agent.cmd` (cmd.exe reads a running `.cmd` file as it goes, so replace the launcher by hand with the agent stopped), tests, DEV-only files. There is no rollback yet: a bad but valid package has to be fixed by shipping a new one, or by hand on PROD. Add `--approval-ops agent.update` to the agent's command line if you also want a person on PROD to approve every update.

### 1.4 Cleanup (hourly)

```bat
schtasks /create /tn talkdisk-cleanup /sc hourly /it /tr "uv run --directory C:\talkdisk-agent python src\cleanup.py --root \\tsclient\Z\talkdisk"
```

This deletes job files and schedule run results older than 24h. Add `--dry-run` to preview what it would delete.

---

## 2. DEV: set up the client side

```bash
cd /home/t/clone/mcp-talking-disk
uv sync                      # optional: creates .venv; dev side needs only the standard library
export TALKDISK_ROOT=/mnt/c/talkdisk
mkdir -p /mnt/c/talkdisk
uv run python src/dev_client.py status   # agent_alive should be true once PROD is running
uv run python src/dev_client.py run file.exists 'path=D:\landing'
```

There is no separate dev server to start. **The MCP server is started by the AI tool** (Claude Code or Copilot) when a session opens. While it runs, it also:

- answers PROD's value-store (kv) requests, and
- copies result timings into `.talkdisk/jobs.db` every 10 seconds.

When no AI session is open, but PROD scripts use the prod → dev channel, run the responder yourself:

```bash
TALKDISK_ROOT=/mnt/c/talkdisk uv run python src/dev_responder.py serve
```

To keep the audit database complete when no AI session runs for days, sync from cron. Results on the share are deleted after 24h:

```bash
( crontab -l 2>/dev/null; echo '*/30 * * * * TALKDISK_ROOT=/mnt/c/talkdisk python3 /home/t/clone/mcp-talking-disk/src/dev_client.py sync >/dev/null 2>&1' ) | crontab -
```

---

## 3. Connect the MCP server to AI tools

The server is `mcp_server.py`. It uses stdio and only the standard library, and needs two environment variables:

| Variable | Value |
|---|---|
| `TALKDISK_ROOT` | the shared folder as DEV sees it (`/mnt/c/talkdisk`) |
| `.env` | optional on DEV, required on PROD: copy `.env.example` to `.env` next to the code and fill in that machine's section (SHARED / DEV / PROD). The MCP server loads it at start; real environment variables win |
| `TALKDISK_DATA_DIR` | optional: folder for the local SQLite DBs and logs (default `<project>/.talkdisk`, gitignored) |
| `TALKDISK_DB` | optional: the audit/ID database file (default `<data dir>/jobs.db`) |

### 3.1 Claude Code (CLI and VS Code extension)

The repo already contains **`.mcp.json`**, which is project scope:

```json
{
  "mcpServers": {
    "talkdisk": {
      "type": "stdio",
      "command": "python3",
      "args": ["/home/t/clone/mcp-talking-disk/src/mcp_server.py"],
      "env": { "TALKDISK_ROOT": "/mnt/c/talkdisk" }
    }
  }
}
```

1. Open Claude Code in this folder. Approve `talkdisk` when asked, or run `/mcp` and approve it there.
2. Check it:

   ```bash
   claude mcp get talkdisk        # Status should be connected (not "pending approval")
   ```
3. In a session, ask Claude to call `prod_status`.

To use it from **any** folder, register it at user scope instead:

```bash
claude mcp add talkdisk -s user \
  -e TALKDISK_ROOT=/mnt/c/talkdisk \
  -- python3 /home/t/clone/mcp-talking-disk/src/mcp_server.py
```

After changing `mcp_server.py`, restart the session or reconnect under `/mcp` so the new tools load.

### 3.2 GitHub Copilot in VS Code (Chat, agent mode)

The repo contains **`.vscode/mcp.json`**. VS Code uses a top-level `servers` key:

```json
{
  "servers": {
    "talkdisk": {
      "type": "stdio",
      "command": "python3",
      "args": ["/home/t/clone/mcp-talking-disk/src/mcp_server.py"],
      "env": { "TALKDISK_ROOT": "/mnt/c/talkdisk" }
    }
  }
}
```

1. Open the folder in VS Code (connected to **WSL**, so `python3` and these paths resolve).
2. Open `.vscode/mcp.json`; VS Code shows a **Start** link above the server. Or run **MCP: List Servers** → `talkdisk` → Start.
3. In Copilot Chat, switch to **Agent** mode and open the tools picker. The `talkdisk` tools appear there.

**If VS Code runs on Windows without the WSL connection**, launch through `wsl`:

```json
"talkdisk": {
  "type": "stdio",
  "command": "wsl",
  "args": ["-e", "env", "TALKDISK_ROOT=/mnt/c/talkdisk", "python3", "/home/t/clone/mcp-talking-disk/src/mcp_server.py"]
}
```

### 3.3 GitHub Copilot CLI

Copilot CLI does **not** read `.vscode/mcp.json`. It reads a project `.mcp.json` with the `mcpServers` key, which is the same file Claude Code uses. Start `copilot` in this folder and check with `/mcp`. To register it for the user (`~/.copilot/mcp-config.json`):

```bash
copilot mcp add talkdisk -- python3 /home/t/clone/mcp-talking-disk/src/mcp_server.py
```

Then set `TALKDISK_ROOT` in your shell profile, or add an `env` block for the server in `~/.copilot/mcp-config.json`.

Config formats change between versions. If a client does not pick the server up, check its current documentation:
- [VS Code MCP configuration reference](https://code.visualstudio.com/docs/copilot/reference/mcp-configuration)
- [Copilot CLI: add MCP servers](https://docs.github.com/en/copilot/how-tos/copilot-cli/customize-copilot/add-mcp-servers)

### 3.4 Check any client end to end

Ask the AI to:

1. call `prod_status`. The answer should show `agent_alive: true`.
2. call `prod_file` with `action=exists` and a path inside `TALKDISK_FILE_ROOTS`.
3. call `prod_sql` with `SELECT 1 AS ok` on a configured host.
4. call `prod_history`. The job from step 3 should show `picked_up_at`, `started_at` and `finished_at`.

---

## 4. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `prod_status`: `agent_alive: false` | Agent not running, or RDP disconnected | Reconnect RDP with drive redirection; run `start_prod_agent.cmd` |
| Job stays `queued` | Agent down, or it can't see the share | Same as above; check `agent.log` |
| `config_error: no credentials for host` | Host key not in the `.env` | Add `SQL_<HOSTKEY>_USER/PASSWORD`; the key is the host upper-cased with non-alphanumerics → `_` |
| `config_error: az is not logged in` | Azure token expired | `az login --use-device-code` on PROD |
| `rejected: ... outside the allowed folders` | Path not under `TALKDISK_FILE_ROOTS` | Add the folder to the `.env` (deliberately), or use an allowed path |
| `rejected: storage account ... not in TALKDISK_BLOB_ACCOUNTS` | Account not allowlisted | Add it to the `.env` |
| `awaiting_approval` forever | Nobody approved on PROD | `uv run python src/prod_agent.py approvals` on PROD |
| MCP tools missing in Claude | Server not approved, or session not restarted | `/mcp` → approve or reconnect |
| MCP tools missing in Copilot | Server not started, or not in Agent mode | **MCP: List Servers** → Start; switch Chat to Agent |
| `history` is missing timings | No sync before the 24h cleanup | Keep an AI session open, or add the DEV cron sync (section 2) |

Logs:
- `C:\talkdisk\agent.log`: jobs, approvals and schedules.
- `C:\talkdisk\to_dev\dev.log`: prod → dev requests.
- Full per-job audit: `src/dev_client.py history --id N`.
