"""Look at the run records, and decide what the orchestrator cannot decide.

Usage:
    python manage.py list                  # records that are not final
    python manage.py list --all
    python manage.py rerun <record>        # start this run again
    python manage.py dismiss <record>      # never start this run, or accept its failure

Add --environment pre or prod for another environment than dev. ``rerun`` and
``dismiss`` write a message file, and the orchestrator applies it.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))

from workflow_orchestrator.orchestrator.engine import OPEN  # noqa: E402
from workflow_orchestrator.orchestrator.messages import send  # noqa: E402
from workflow_orchestrator.orchestrator.store import BlobStore  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["list", "rerun", "dismiss"])
    parser.add_argument("record", nargs="?")
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--environment", default="dev", choices=["dev", "pre", "prod"])
    args = parser.parse_args()
    store = BlobStore(args.environment)

    if args.command == "list":
        for name in store.list("runs"):
            record = store.read(name)
            if args.all or record["status"] in (*OPEN, "failed"):
                print(f"{record['status']:<10} {record['id']}  {record['error'] or ''}")
        return
    if not args.record:
        parser.error(f"{args.command} needs a record, see: python manage.py list")
    if f"runs/{args.record}.json" not in store.list("runs"):
        parser.error(f"no record {args.record!r}, see: python manage.py list --all")
    send({"command": args.command, "record": args.record}, store)
    print(f"Sent. The orchestrator applies {args.command} in its next cycle.")


if __name__ == "__main__":
    main()
