"""Deploy the ORE Desk jobs to Datatailr.

Run it from the repository root, with one target:

    python ore_desk/deploy.py service    # ORE Desk Pricing API
    python ore_desk/deploy.py app        # ORE Desk, the web app
    python ore_desk/deploy.py workflow   # ORE Desk Nightly Risk, scheduled on weekdays at 22:00 UTC
    python ore_desk/deploy.py all        # all three (the default)

No job needs a budget or a secret. The app gives access to the group in APP_GROUP.
"""

import sys
from pathlib import Path

from datatailr import ACL, App, Group, Permission, Resources, Service

APP_GROUP = "dtusers"  # this group can open, operate and change the app

ROOT = Path(__file__).parent
SECTION = "ORE Desk"  # the launcher section for the app and the service
PYTHON = "3.12"  # the ORE wheel has Linux builds for Python 3.10, 3.11 and 3.12


def requirements(folder: str) -> str:
    return str(ROOT / folder / "requirements.txt")


def app_acl() -> ACL:
    """Access to the app for one group. The call asks the platform for the group, so it runs at deploy time only."""
    group = Group.get(APP_GROUP)
    return ACL({
        Permission.READ: [group],
        Permission.OPERATE: [group],
        Permission.ACCESS: [group],
        Permission.WRITE: [group],
    })


def deploy_service():
    from ore_desk.services import pricing_api

    Service(
        name="ORE Desk Pricing API",  # other jobs reach it at http://ore-desk-pricing-api
        entrypoint=pricing_api.main,
        # ORE runs the bumped valuations of one request in parallel processes.
        # Datatailr provisions a node that fits these numbers, so raise them if the pricer is slow.
        resources=Resources(memory="4g", cpu=2),
        python_version=PYTHON,
        python_requirements=requirements("services"),
        app_section=SECTION,
    ).run()


def deploy_app():
    import ore_desk.desk_app.app as desk_app_entrypoint

    App(
        name="ORE Desk",
        entrypoint=desk_app_entrypoint,
        framework="fastapi",
        resources=Resources(memory="512m", cpu=0.25),  # the app does not load ORE
        python_version=PYTHON,
        python_requirements=requirements("desk_app"),
        app_section=SECTION,
        acl=app_acl(),
    ).run()


def deploy_workflow():
    from ore_desk.workflows.nightly_risk import nightly_risk

    nightly_risk()  # saves the workflow with its schedule. The first deploy also starts one run


def deploy_all():
    deploy_service()
    deploy_app()
    deploy_workflow()


TARGETS = {"service": deploy_service, "app": deploy_app, "workflow": deploy_workflow, "all": deploy_all}

if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else "all"
    if target not in TARGETS:
        print(f"Unknown target: {target}")
        print(__doc__)
        sys.exit(1)
    sys.path.append(str(ROOT.parent))  # so "python ore_desk/deploy.py" finds the package
    TARGETS[target]()
