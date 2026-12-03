#!/usr/bin/env bash
# Run on DEV: build + sign a code package and queue agent.update; PROD verifies, deploys and restarts itself.
# Extra args pass through, e.g. --force  or  --note "why". Needs TALKDISK_UPDATE_KEY in .env (same as PROD).
source "$(dirname "${BASH_SOURCE[0]}")/_run.sh"
export TALKDISK_ROOT="${TALKDISK_ROOT:-/mnt/c/talkdisk}"
run_py src/dev_client.py update "$@" && run_py src/dev_client.py status
