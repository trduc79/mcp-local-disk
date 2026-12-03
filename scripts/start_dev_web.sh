#!/usr/bin/env bash
# DEV dashboard on http://127.0.0.1:8765 (next free port if taken); opens the browser. Add --no-open to skip.
source "$(dirname "${BASH_SOURCE[0]}")/_run.sh"
export TALKDISK_ROOT="${TALKDISK_ROOT:-/mnt/c/talkdisk}"
OPEN=--open; ARGS=()
for a in "$@"; do [ "$a" = "--no-open" ] && OPEN= || ARGS+=("$a"); done
run_py src/talkdisk_web.py dev $OPEN "${ARGS[@]}"
