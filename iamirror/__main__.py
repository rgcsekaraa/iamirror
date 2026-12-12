"""Command line:

  python -m iamirror run    jobs.yaml [--job NAME] [--dry-run] [--max-runtime-min N]
  python -m iamirror verify jobs.yaml
  python -m iamirror audit  jobs.yaml [--job NAME]   # compare with the source's own hashes
  python -m iamirror status jobs.yaml
  python -m iamirror unlock jobs.yaml        # clear a stuck lock after a crash
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections import Counter

import yaml

from .engine import Runner
from .http import new_session
from .ia import IA
from .state import LockHeld


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="iamirror")
    p.add_argument("command", choices=["run", "verify", "audit", "status", "unlock"])
    p.add_argument("config")
    p.add_argument("--job", help="run only this job")
    p.add_argument("--dry-run", action="store_true",
                   help="resolve sources and show the plan; write nothing")
    p.add_argument("--max-runtime-min", type=float, default=None,
                   help="stop starting new files after this long (GitHub Actions: 330)")
    p.add_argument("-v", "--verbose", action="store_true")
    a = p.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-5s %(threadName)-10s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("urllib3").setLevel(logging.WARNING)

    with open(a.config) as f:
        cfg = yaml.safe_load(f)
    for k in ("control_item", "jobs"):
        if k not in cfg:
            print(f"config is missing '{k}'", file=sys.stderr)
            return 2

    sess = new_session()
    ia = IA(sess, os.environ.get("IA_ACCESS"), os.environ.get("IA_SECRET"),
            dry_run=a.dry_run)
    if not a.dry_run and a.command != "status" and not (ia.access and ia.secret):
        print("set IA_ACCESS and IA_SECRET (keys from https://archive.org/account/s3.php)",
              file=sys.stderr)
        return 2
    runner = Runner(cfg, ia, sess,
                    a.max_runtime_min * 60 if a.max_runtime_min else None)

    try:
        if a.command in ("run", "verify", "audit"):
            code = {"run": lambda: runner.run(a.job), "verify": runner.verify,
                    "audit": lambda: runner.audit(a.job)}[a.command]()
            if runner.interrupted:
                # state is saved; don't wait for in-flight upload threads
                logging.shutdown()
                os._exit(code or 1)
            return code
        if a.command == "unlock":
            runner.state.force_unlock()
            print("lock cleared")
            return 0
        runner.state.load()
        files = runner.state.data["files"]
        print(f"manifest generation {runner.state.data.get('generation')}, "
              f"updated {runner.state.data.get('updated')}")
        print(dict(Counter(e.get("status") for e in files.values())))
        for sid, e in sorted(files.items()):
            if e.get("status") in ("failed", "pending", "darked"):
                print(f"  {e['status']:8} {e.get('item')}/{e.get('key')}: {e.get('error')}")
        return 0
    except LockHeld as e:
        print(f"not running: {e}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    sys.exit(main())
