#!/usr/bin/env bash
# DEV MCP server (stdio) + kv/reply responder. Normally your MCP client launches it; this is for a manual run.
# TALKDISK_ROOT defaults to /mnt/c/talkdisk (override by exporting it or setting it in .env).
source "$(dirname "${BASH_SOURCE[0]}")/_run.sh"
export TALKDISK_ROOT="${TALKDISK_ROOT:-/mnt/c/talkdisk}"
run_py src/mcp_server.py "$@"
