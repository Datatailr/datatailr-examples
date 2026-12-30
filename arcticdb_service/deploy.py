"""Deploy in DEV. Promote the same version to PRE and PROD using the platform."""

import argparse
import os

from arctic_service.arctic_client import instance_name
from arctic_service.settings import deployment_acl, live_libraries, storage_bucket

CLIENT = ["requests>=2.32"]
POLARS = "polars>=1.30,<2"
WEB = ["fastapi>=0.115,<1", "uvicorn>=0.34,<1"]


def deploy(target):
    from datatailr import App, Resources, Schedule, Service, User
    from datatailr.scheduler import Workflow

    owner = User.signed_user()
    name = instance_name()
    readers = os.getenv("ARCTIC_READ_GROUP", "").strip()
    writers = os.getenv("ARCTIC_WRITE_GROUP", "").strip()
    if target in ("all", "service"):
        from arctic_service.service import main

        prefix = os.environ.get("ARCTIC_PREFIX", name)
        print(f"Deploying {name} in DEV with Blob prefix {storage_bucket(prefix, 'dev')}/ ...", flush=True)
        service = Service(
            name=name,
            entrypoint=main,
            python_version="3.12",
            resources=Resources(cpu=0.5, memory="2g"),
            python_requirements=WEB
            + CLIENT
            + [POLARS, "arcticdb==7.4.0", "pyarrow", "pandas==2.3.3", "numpy==2.2.6", "pydantic>=2,<3"],
            acl=deployment_acl(owner, readers, writers),
            env_vars={
                "ARCTIC_OWNER": owner.name,
                "ARCTIC_PREFIX": prefix,
                "ARCTIC_READ_GROUP": readers,
                "ARCTIC_WRITE_GROUP": writers,
                "ARCTIC_LIVE_LIBRARIES": ",".join(live_libraries()),
                "ARCTIC_SEED": os.getenv("ARCTIC_SEED", "1"),
            },
        )
        ok, result = service.run()
        if not ok:
            raise SystemExit(f"Service deployment failed: {result}")

    if target in ("all", "explorer"):
        from arctic_service import explorer

        title = f"ArcticDB Explorer {owner.user_id}"
        print(f"Deploying {title} in DEV ...", flush=True)
        app = App(
            name=title,
            app_section="ArcticDB",
            entrypoint=explorer,
            framework="fastapi",
            python_version="3.12",
            resources=Resources(cpu=0.25, memory="768m"),
            python_requirements=CLIENT + ["fastapi", "uvicorn", "jinja2", "python-multipart"],
            acl=deployment_acl(owner, readers, writers),
            env_vars={"ARCTIC_SERVICE": name},
        )
        ok, result = app.run()
        if not ok:
            raise SystemExit(f"Explorer deployment failed: {result}")
        print(f"Once the jobs start, open {title} in the ArcticDB section of the app launcher.")

    if target in ("verify", "retention"):
        from arctic_service.check import expire_live, verify_versions

        scheduled = target == "retention"
        if scheduled and not live_libraries():
            raise SystemExit("Set ARCTIC_LIVE_LIBRARIES on the service and retention workflow first")
        job = Workflow(
            name=f"{name}-{target}",
            schedule=Schedule(cron_expression="0 0 * * *", timezone="UTC") if scheduled else None,
            python_version="3.12",
            python_requirements=CLIENT if scheduled else CLIENT + [POLARS],
            resources=Resources(cpu=0.25, memory="768m"),
            env_vars={"ARCTIC_SERVICE": name, "ARCTIC_LIVE_LIBRARIES": ",".join(live_libraries())},
        )
        with job:
            try:
                if scheduled:
                    expire_live()
                else:
                    verify_versions()
            finally:
                # Task registration enables auto-run. Submit once below and check the result.
                job.set_autorun(False)
                job.set_instant_run(False)
        print(f"Submitting {name}-{target} in DEV ...", flush=True)
        ok, result = job.run()
        if not ok:
            raise SystemExit(f"Workflow submission failed: {result}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "target", choices=["all", "service", "explorer", "verify", "retention"], nargs="?", default="all"
    )
    deploy(parser.parse_args().target)
