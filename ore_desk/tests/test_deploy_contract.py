"""What each job gives to Datatailr, checked with recorders: nothing is deployed."""

import json
import subprocess
import sys
from pathlib import Path

import pytest
from datatailr import Resources

PACKAGE = Path(__file__).resolve().parents[1]
ROOT = PACKAGE.parent
ORE_WHEEL = "open-source-risk-engine==1.8.18.0"


@pytest.fixture
def deployed(monkeypatch, tmp_path):
    """The jobs that deploy.py runs. The current folder is not the repository root."""
    import ore_desk.deploy as d

    monkeypatch.chdir(tmp_path)
    jobs = []

    class Recorder:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def run(self):
            jobs.append(self.kwargs)

    monkeypatch.setattr(d, "Service", Recorder)
    monkeypatch.setattr(d, "App", Recorder)
    monkeypatch.setattr(d, "app_acl", lambda: "the-acl")  # the real one asks the platform for a group
    return d, jobs


def requirements(job: dict) -> list[str]:
    return Path(job["python_requirements"]).read_text().split()


def test_targets():
    import ore_desk.deploy as d

    assert set(d.TARGETS) == {"service", "app", "workflow", "all"}


def test_service_job(deployed):
    d, jobs = deployed
    d.deploy_service()
    (job,) = jobs
    assert job["name"] == "ORE Desk Pricing API"
    assert job["resources"] == Resources(memory="4g", cpu=2)
    assert job["python_version"] == "3.12" and job["app_section"] == "ORE Desk"
    assert ORE_WHEEL in requirements(job)
    assert callable(job["entrypoint"]) and job["entrypoint"].__name__ == "main"
    assert "budget" not in job and "acl" not in job


def test_the_service_requires_the_pinned_mcp_package(deployed):
    d, jobs = deployed
    d.deploy_service()
    (job,) = jobs
    assert "mcp==2.3.0" in requirements(job)


def test_app_job(deployed):
    d, jobs = deployed
    d.deploy_app()
    (job,) = jobs
    assert job["name"] == "ORE Desk" and job["framework"] == "fastapi"
    assert job["resources"] == Resources(memory="512m", cpu=0.25)
    assert job["python_version"] == "3.12" and job["app_section"] == "ORE Desk"
    assert job["entrypoint"].__name__ == "ore_desk.desk_app.app"
    assert not any("risk-engine" in line for line in requirements(job))
    assert "budget" not in job
    assert job["acl"] == "the-acl"  # the group dtusers gets access to the app


def test_only_the_service_and_the_workflow_install_ore():
    with_ore = sorted(
        path.parent.name for path in PACKAGE.glob("*/requirements.txt") if ORE_WHEEL in path.read_text().split()
    )
    assert with_ore == ["services", "workflows"]


def test_importing_deploy_loads_no_job_module():
    code = "import sys, ore_desk.deploy; print(sorted(m for m in sys.modules if m.startswith('ore_desk.')))"
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "['ore_desk.deploy']"


def test_license_files_and_metadata_exist():
    assert "Quaternion" in (PACKAGE / "LICENSE-ORE.txt").read_text()
    assert (PACKAGE / "desk_app" / "static" / "vendor" / "LICENSE-chartjs.md").is_file()
    metadata = json.loads((PACKAGE / "metadata.json").read_text())
    assert metadata["name"] == "ORE Desk" and "swaptions" in metadata["tags"]


def test_git_ignores_no_file_that_a_job_needs():
    """Datatailr does not package a file that git ignores, and a global rule such as *.csv is common."""
    skipped = ("__pycache__", ".DS_Store", ".pytest_cache")  # the packager leaves these out too
    needed = [p for p in PACKAGE.rglob("*") if p.is_file() and not set(p.parts) & set(skipped) and p.suffix != ".pyc"]
    done = subprocess.run(["git", "check-ignore", "--stdin"], input="\n".join(map(str, needed)), cwd=ROOT, capture_output=True, text=True)
    assert done.stdout.strip() == ""


def test_readme_names_the_three_jobs_and_the_banner():
    readme = (PACKAGE / "README.md").read_text()
    for text in ("ORE Desk Pricing API", "ORE Desk Nightly Risk", "http://ore-desk-pricing-api", "2025-02-10", "Modified BSD"):
        assert text in readme


def test_importing_deploy_does_not_call_the_platform():
    """A reader with no Datatailr login can import deploy.py and run the tests."""
    code = (
        "import datatailr\n"
        "def no_platform(*args, **kwargs):\n"
        "    raise RuntimeError('the import called the platform')\n"
        "datatailr.Group.get = no_platform\n"
        "import ore_desk.deploy\n"
        "print('imported')\n"
    )
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True)
    assert done.stdout.strip() == "imported", done.stderr[-300:]
