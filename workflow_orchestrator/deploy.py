"""Deploy the orchestrator and the sample workflows on Datatailr.

Usage:
    python deploy.py              # triggers, sample workflows, service and app
    python deploy.py triggers     # only add the missing triggers to blob storage
    python deploy.py service      # only the orchestrator service
    python deploy.py app          # only the Workflow Rules app
    python deploy.py workflows    # only save the sample workflows
    python deploy.py run          # start the first sample workflow

People change triggers in the Workflow Rules app, so ``triggers`` keeps what it
finds in blob storage. These two commands handle the differences:

    python deploy.py triggers --replace   # make blob storage equal to triggers/
    python deploy.py pull                 # make triggers/ equal to blob storage

``triggers`` and ``pull`` accept an environment: ``python deploy.py triggers prod``.
Use it after you promote the jobs. The other targets deploy to dev.

Only you can open the service and the app. To open them for a group, set
ORCHESTRATOR_GROUP to its name each time that you deploy them.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
# Make the package importable when this file is run as a script.
sys.path.append(str(HERE.parent))

from workflow_orchestrator.orchestrator.store import BlobStore  # noqa: E402
from workflow_orchestrator.orchestrator.triggers import load_directory  # noqa: E402


def deploy_triggers(environment: str = "dev", replace: bool = False, store: BlobStore | None = None) -> None:
    """Copy the trigger files to blob storage. Without ``replace``, only add the missing ones."""
    files = load_directory(HERE / "triggers")  # raises before any write if a file is invalid
    store = store or BlobStore(environment)
    stored = {name.rsplit("/", 1)[-1]: store.read(name) for name in store.list("triggers")}
    jobs = {content.get("job_to_start") for content in stored.values()}
    for name, content in files.items():
        if stored.get(name) == content:
            continue
        if not replace and (name in stored or content["job_to_start"] in jobs):
            print(f"kept the trigger for {content['job_to_start']} in {environment}, it differs from {name}")
            continue
        store.write(f"triggers/{name}", content)
        print(f"wrote {name} to {environment}")
    for name in stored.keys() - files.keys() if replace else ():
        store.delete(f"triggers/{name}")
        print(f"removed {name} from {environment}")


def pull_triggers(environment: str = "dev", store: BlobStore | None = None, folder: Path = HERE / "triggers") -> None:
    """Copy the triggers from blob storage to the repo, for example to commit them."""
    store = store or BlobStore(environment)
    stored = {name.rsplit("/", 1)[-1]: store.read(name) for name in store.list("triggers")}
    if not stored:
        raise SystemExit(f"{environment} has no triggers, so nothing changed.")
    for old in folder.glob("*.json"):
        if old.name not in stored:
            old.unlink()
    for name, content in stored.items():
        (folder / name).write_text(json.dumps(content, indent=2) + "\n")
    print(f"copied {len(stored)} triggers from {environment}")


def deploy_workflows() -> None:
    from workflow_orchestrator.workflows.sample import WORKFLOWS

    for sample in WORKFLOWS:
        sample(save_only=True)


def access(env=os.environ) -> dict:
    """Who can open the service and the app. Only you can, unless ORCHESTRATOR_GROUP names a group.

    The group can open both, so its members can change the rules. Only you can
    deploy, stop or promote them.
    """
    name = env.get("ORCHESTRATOR_GROUP", "").strip()
    if not name:
        return {}  # the default of Datatailr: only the user that deploys
    from datatailr import ACL, Group, Permission, User

    owner = User.signed_user()
    readers = [owner, Group.get(name)]  # raises before the deployment if the group does not exist
    return {
        "acl": ACL(
            {
                Permission.READ: readers,
                Permission.ACCESS: readers,
                Permission.WRITE: [owner],
                Permission.OPERATE: [owner],
                Permission.PROMOTE: [owner],
            }
        )
    }


def deploy_service() -> None:
    from datatailr import Resources, Service

    from workflow_orchestrator.orchestrator.service import main

    ok, answer = Service(
        name="Workflow Orchestrator",
        entrypoint=main,
        resources=Resources(memory="512m", cpu=0.5),
        python_requirements=str(HERE / "requirements.txt"),
        **access(),
    ).run()
    if not ok:
        raise SystemExit(f"The service did not deploy: {answer}")


def deploy_app() -> None:
    from datatailr import App, Resources

    import workflow_orchestrator.rules_app.app as entrypoint

    ok, answer = App(
        name="Workflow Rules",
        entrypoint=entrypoint,
        framework="fastapi",
        resources=Resources(memory="512m", cpu=0.25),
        python_requirements=str(HERE / "requirements.txt"),
        **access(),
    ).run()
    if not ok:
        raise SystemExit(f"The app did not deploy: {answer}")


def run_sample() -> None:
    from datatailr import Workflow

    ok, answer = Workflow(name="sample_load_prices-daily", get_existing=True).start(trigger_now=True)
    if not ok:
        raise SystemExit(f"sample_load_prices-daily did not start: {answer}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    targets = ["all", "triggers", "pull", "workflows", "service", "app", "run"]
    parser.add_argument("target", nargs="?", default="all", choices=targets)
    parser.add_argument("environment", nargs="?", choices=["dev", "pre", "prod"])
    parser.add_argument("--replace", action="store_true")
    args = parser.parse_args()
    if args.environment and args.target not in ("triggers", "pull"):
        parser.error(f"{args.target} deploys to dev only")
    if args.replace and args.target != "triggers":
        parser.error("--replace works with triggers only")
    if args.target in ("all", "triggers"):
        deploy_triggers(args.environment or "dev", args.replace)
    if args.target == "pull":
        pull_triggers(args.environment or "dev")
    if args.target in ("all", "workflows"):
        deploy_workflows()
    if args.target in ("all", "service"):
        deploy_service()
    if args.target in ("all", "app"):
        deploy_app()
    if args.target == "run":
        run_sample()
