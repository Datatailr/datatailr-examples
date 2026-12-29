"""Deploy the service and explorer to DEV or run a verification workflow."""

import argparse

from arctic_demo.settings import instance_name

CLIENT = ["numpy==2.2.6", "pandas==2.3.3", "requests>=2.32"]
WEB = ["fastapi>=0.115,<1", "uvicorn>=0.34,<1"]


def deploy(target):
    from datatailr import App, Resources, Service, User, workflow

    name = instance_name()
    if target in ("all", "service"):
        from arctic_demo.service import main

        print(f"Deploying {name} in DEV with Blob prefix {name}-dev/ ...", flush=True)
        service = Service(
            name=name,
            entrypoint=main,
            python_version="3.12",
            resources=Resources(cpu=0.5, memory="2g"),
            python_requirements=WEB + CLIENT + ["arcticdb==7.4.0", "pydantic>=2,<3"],
            env_vars={"ARCTIC_OWNER": User.signed_user().name, "ARCTIC_BUCKET": name + "-dev"},
        )
        ok, result = service.run()
        if not ok:
            raise SystemExit(f"Service deployment failed: {result}")

    if target in ("all", "explorer"):
        from arctic_demo import explorer

        title = f"ArcticDB Explorer {User.signed_user().user_id}"
        print(f"Deploying {title} in DEV ...", flush=True)
        app = App(
            name=title,
            app_section="ArcticDB",
            entrypoint=explorer,
            framework="fastapi",
            python_version="3.12",
            resources=Resources(cpu=0.25, memory="768m"),
            python_requirements=CLIENT + ["fastapi", "uvicorn", "jinja2", "python-multipart"],
            env_vars={"ARCTIC_SERVICE": name},
        )
        ok, result = app.run()
        if not ok:
            raise SystemExit(f"Explorer deployment failed: {result}")

        print(f"Once the jobs start, open {title} in the ArcticDB section of the app launcher.")

    if target == "verify":
        from arctic_demo.check import verify_versions

        @workflow(
            name=f"{name}-verify",
            python_version="3.12",
            python_requirements=CLIENT,
            resources=Resources(cpu=0.25, memory="768m"),
            env_vars={"ARCTIC_SERVICE": name},
        )
        def check():
            verify_versions()

        print(f"Submitting {name}-verify in DEV to check both sample versions ...", flush=True)
        check()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=["all", "service", "explorer", "verify"], nargs="?", default="all")
    deploy(parser.parse_args().target)
