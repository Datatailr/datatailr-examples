"""Start the nightly risk workflow from the app."""

import os

WORKFLOW_NAME = "ORE Desk Nightly Risk"


class RunRefused(Exception):
    """The workflow did not start. The text is ready to show to the trader."""


def start_nightly_risk() -> str:
    """Start one run of the deployed workflow now."""
    if not os.environ.get("DATATAILR_JOB_TYPE"):
        raise RunRefused("The workflow runs only on Datatailr. On a laptop, run: python ore_desk/run_local.py risk")
    from datatailr import Environment, Workflow  # loaded here: only this call needs the SDK

    environment = os.environ.get("DATATAILR_JOB_ENVIRONMENT", "dev").lower()
    try:
        workflow = Workflow(name=WORKFLOW_NAME, environment=Environment(environment), get_existing=True)
        ok, message = workflow.start(trigger_now=True)
    except Exception as error:
        if "does not exist" in str(error):
            raise RunRefused(f"The workflow '{WORKFLOW_NAME}' is not deployed in this environment.") from error
        raise RunRefused(f"The workflow did not start: {type(error).__name__}") from error
    if not ok:
        raise RunRefused(f"The workflow did not start: {message}")
    return str(message)
