"""Delete bridge files older than a cutoff (default 24h). Run from a scheduler.

    python src/cleanup.py --root \\\\tsclient\\Z\\talkdisk            # delete
    python src/cleanup.py --root /mnt/c/talkdisk --dry-run           # just list

Touches only:
  * jobs/<id>/ and to_dev/<id>/  whole id folders whose newest file is older than the cutoff
  * schedules/<id>/runs/<minute>/  run folders older than the cutoff
  * schedules/<id>/              the folder of a schedule DEV has removed, once everything in it is old
Schedule definitions (schedules/<id>/main.json) are never deleted by age.
Job IDs live in the DEV-local SQLite DB, so they keep increasing after cleanup.
agent.log is rotated to agent.log.1 when it exceeds --max-log-mb.
"""

import argparse
import os
import shutil
import time

import talkdisk_common as tc
import talkdisk_sql


def _newest(path):
    """Newest mtime of a folder and everything in it (the folder itself if empty)."""
    newest = os.path.getmtime(path)
    for dp, dns, fns in os.walk(path):
        for n in dns + fns:
            try:
                newest = max(newest, os.path.getmtime(os.path.join(dp, n)))
            except FileNotFoundError:
                pass
    return newest


def main():
    talkdisk_sql._ensure_env()  # always load .env (real environment variables win)
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--max-age-hours", type=float, default=24.0)
    ap.add_argument("--max-log-mb", type=float, default=50.0)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    root = tc.resolve_root(args.root)
    cutoff = time.time() - args.max_age_hours * 3600
    removed = 0
    say = ("would delete " if args.dry_run else "delete ")

    for base in tc.channel_dirs(root):
        for i in tc.list_ids(base):
            d = tc.id_dir(base, i)
            try:
                if _newest(d) < cutoff:
                    print(say + d)
                    if not args.dry_run:
                        shutil.rmtree(d, ignore_errors=True)
                    removed += 1
            except FileNotFoundError:
                pass

    sdir = tc.schedules_dir(root)
    for sid in tc.list_ids(sdir):
        d = tc.id_dir(sdir, sid)
        runs = os.path.join(d, "runs")
        for name in (os.listdir(runs) if os.path.isdir(runs) else []):
            path = os.path.join(runs, name)
            try:
                if os.path.isdir(path) and _newest(path) < cutoff:
                    print(say + path)
                    if not args.dry_run:
                        shutil.rmtree(path, ignore_errors=True)
                    removed += 1
            except FileNotFoundError:
                pass
        if not os.path.exists(os.path.join(d, tc.MAIN_FILE)):  # removed by DEV: drop the leftovers once old
            try:
                if _newest(d) < cutoff:
                    print(say + d)
                    if not args.dry_run:
                        shutil.rmtree(d, ignore_errors=True)
                    removed += 1
            except FileNotFoundError:
                pass

    for log_path in (os.path.join(root, "agent.log"), os.path.join(tc.to_dev_dir(root), "dev.log")):
        if os.path.exists(log_path) and os.path.getsize(log_path) > args.max_log_mb * 1024 * 1024:
            print(("would rotate " if args.dry_run else "rotate ") + log_path)
            if not args.dry_run:
                os.replace(log_path, log_path + ".1")

    print("%s %d item(s) older than %sh" % ("matched" if args.dry_run else "removed",
                                            removed, args.max_age_hours))


if __name__ == "__main__":
    main()
