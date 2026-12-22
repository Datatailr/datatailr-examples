"""Deploy the Valuation Desk add-in to Datatailr.

Run it from the repository root, with one target:

    python valuation_desk/deploy.py excel   # Valuation Desk Tools, the Excel add-in
    python valuation_desk/deploy.py all     # everything (the default)

The add-in is the only job, so both targets do the same thing.
The budget "Research" must exist first. An administrator creates it.

To give the SEC a contact for its fair-use rules, set VALUATION_DESK_SEC_CONTACT before you deploy.
The add-in sends it in the User-Agent header of each SEC request.
"""

import os
import sys
from pathlib import Path

from datatailr import ExcelAddin, Resources

ROOT = Path(__file__).parent
SECTION = "Banking"  # the launcher section of the add-in
# A budget name has no space and no quote mark, because the SDK quotes an argument that has one.
BUDGET = "Research"
CONTACT_VARIABLE = "VALUATION_DESK_SEC_CONTACT"


def deploy_excel():
    from valuation_desk.excel.valuation_tools import main

    options = {}
    contact = os.environ.get(CONTACT_VARIABLE)
    if contact:
        options["env_vars"] = {CONTACT_VARIABLE: contact}
    ExcelAddin(
        name="Valuation Desk Tools",
        entrypoint=main,
        resources=Resources(memory="1g", cpu=0.5),
        python_version="3.12",
        python_requirements=str(ROOT / "excel" / "requirements.txt"),
        app_section=SECTION,
        budget=BUDGET,
        **options,
    ).save()


def deploy_all():
    deploy_excel()


TARGETS = {
    "excel": deploy_excel,
    "all": deploy_all,
}

if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else "all"
    if target not in TARGETS:
        print(f"Unknown target: {target}")
        print(__doc__)
        sys.exit(1)
    sys.path.append(str(ROOT.parent))  # so "python valuation_desk/deploy.py" finds the package
    TARGETS[target]()
