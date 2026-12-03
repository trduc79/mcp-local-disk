"""Code version = the first 10 characters of the git commit hash.

DEV (a git checkout): read from `git rev-parse HEAD`. PROD has no git: the signed update package carries the hash
in src/BUILD_VERSION (written by talkdisk_update.build), and that file wins when present.
"""

import os
import subprocess

LENGTH = 10
STAMP = "BUILD_VERSION"
UNKNOWN = "unknown"


def git_hash(project_dir):
    try:
        out = subprocess.run(["git", "rev-parse", "HEAD"], cwd=project_dir, capture_output=True, text=True,
                             timeout=10, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return None
    h = out.stdout.strip()
    return h[:LENGTH] if out.returncode == 0 and len(h) >= LENGTH else None


def stamped(project_dir):
    try:
        with open(os.path.join(project_dir, "src", STAMP), encoding="utf-8") as fh:
            return fh.read().strip() or None
    except OSError:
        return None


def current(project_dir):
    return stamped(project_dir) or git_hash(project_dir) or UNKNOWN
