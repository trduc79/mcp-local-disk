"""Delete bridge files older than a cutoff (default 24h). Run from a scheduler.

    python cleanup.py --root \\\\tsclient\\Z\\talkdisk            # delete
    python cleanup.py --root /mnt/c/talkdisk --dry-run           # just list

Only touches inbox/, running/, done/, outbox/ of both channels (root and to_dev/).
Job IDs live in the DEV-local SQLite DB, so they keep increasing after cleanup.
agent.log is rotated to agent.log.1 when it exceeds --max-log-mb.
"""

import argparse
import os
import time

import talkdisk_common as tc


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", help="shared folder (or env %s)" % tc.ROOT_ENV)
    ap.add_argument("--max-age-hours", type=float, default=24.0)
    ap.add_argument("--max-log-mb", type=float, default=50.0)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    root = tc.resolve_root(args.root)
    cutoff = time.time() - args.max_age_hours * 3600
    removed = 0
    for d in [os.path.join(b, s) for b in tc.channel_dirs(root) for s in tc.SUBDIRS]:
        if not os.path.isdir(d):
            continue
        for name in os.listdir(d):
            path = os.path.join(d, name)
            try:
                if os.path.isfile(path) and os.path.getmtime(path) < cutoff:
                    print(("would delete " if args.dry_run else "delete ") + path)
                    if not args.dry_run:
                        os.remove(path)
                    removed += 1
            except FileNotFoundError:
                pass

    for log_path in (os.path.join(root, "agent.log"), os.path.join(tc.to_dev_dir(root), "dev.log")):
        if os.path.exists(log_path) and os.path.getsize(log_path) > args.max_log_mb * 1024 * 1024:
            print(("would rotate " if args.dry_run else "rotate ") + log_path)
            if not args.dry_run:
                os.replace(log_path, log_path + ".1")

    print("%s %d file(s) older than %sh" % ("matched" if args.dry_run else "removed",
                                            removed, args.max_age_hours))


if __name__ == "__main__":
    main()
