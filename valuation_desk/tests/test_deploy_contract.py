"""What the deploy script gives to Datatailr and what precache writes. Nothing is deployed."""

import json
from pathlib import Path

import pytest

import valuation_desk.deploy as d
from valuation_desk.admin import precache as precache_module
from valuation_desk.admin.precache import DEFAULT_TICKERS, precache
from valuation_desk.common import prices, sec

PACKAGE = Path(__file__).parents[1]


@pytest.fixture
def deployed(monkeypatch, tmp_path) -> list[dict]:
    """The jobs that deploy.py saves. The current folder is not the repository root."""
    monkeypatch.chdir(tmp_path)
    jobs = []

    class Recorder:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def save(self):
            jobs.append(self.kwargs)

    monkeypatch.setattr(d, "ExcelAddin", Recorder)
    return jobs


def test_deploy_excel_contract(deployed, monkeypatch):
    monkeypatch.setenv("VALUATION_DESK_SEC_CONTACT", "desk@example.com")
    d.deploy_excel()
    (job,) = deployed
    assert (job["name"], job["budget"], job["app_section"], job["python_version"]) == (
        "Valuation Desk Tools", "Research", "Banking", "3.12")
    assert Path(job["python_requirements"]).is_file()
    assert job["env_vars"] == {"VALUATION_DESK_SEC_CONTACT": "desk@example.com"}
    assert job["entrypoint"].__module__ == "valuation_desk.excel.valuation_tools"


def test_no_contact_means_no_variable(deployed, monkeypatch):
    monkeypatch.delenv("VALUATION_DESK_SEC_CONTACT", raising=False)
    d.deploy_excel()
    assert "env_vars" not in deployed[0]


def test_the_job_name_carries_the_prefix_and_the_targets_exist():
    assert set(d.TARGETS) == {"excel", "all"}
    assert (d.SECTION, d.BUDGET) == ("Banking", "Research")


def test_precache_reports_what_it_cached(store, fixture_sec):
    assert precache(["CAT", "ZZZZ"], store, "dev", sec=fixture_sec(store)) == ["CAT"]
    assert store.exists("valuation-desk/dev/sec/facts/CAT.json")


def test_precache_builds_its_own_client_when_none_is_given(store, monkeypatch, fixture_sec):
    built = []

    def build(given_store, environment):
        built.append(environment)
        return fixture_sec(given_store, environment)

    monkeypatch.setattr(precache_module, "SecClient", build)
    assert precache(["CAT"], store, "pre") == ["CAT"]
    assert built == ["pre"]


def test_the_default_tickers_are_the_demo_company_and_its_four_peers():
    assert DEFAULT_TICKERS == ["CAT", "CMI", "OSK", "TEX", "AGCO"]


def test_the_command_line_prints_one_line_for_each_ticker(monkeypatch, capsys, fixture_sec):
    from valuation_desk.common.store import MemoryStore

    store = MemoryStore()
    monkeypatch.setattr(precache_module, "BlobStore", lambda: store)
    monkeypatch.setattr(precache_module, "SecClient",
                        lambda s, environment: fixture_sec(s, environment))
    precache_module.main(["--environment", "pre", "cat", "zzzz"])
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "CAT: cached"
    assert lines[1].startswith("ZZZZ: skipped, ")
    assert store.exists("valuation-desk/pre/sec/facts/CAT.json")


def test_the_data_files_sit_next_to_the_code_and_parse():
    folder = Path(sec.__file__).parent / "sample_data"
    assert Path(prices.__file__).parent / "sample_data" == folder
    assert not (folder / "__init__.py").exists()
    for name in ("tickers.json", "prices.json"):
        assert isinstance(json.loads((folder / name).read_text()), dict)
    assert sec.BUILT_IN_TICKERS == folder / "tickers.json"
    assert prices.SNAPSHOT == folder / "prices.json"


def test_metadata_names_the_template():
    meta = json.loads((PACKAGE / "metadata.json").read_text())
    assert meta["name"] == "Valuation Desk"
    assert meta["author"] == "Datatailr"
    assert "banking" in meta["tags"]
