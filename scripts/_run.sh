#!/usr/bin/env bash
# Shared helper: run a python file from the project root, through uv when available (no manual venv activation).
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
run_py() {
  if command -v uv >/dev/null 2>&1; then uv run python "$@"; else python3 "$@"; fi
}
