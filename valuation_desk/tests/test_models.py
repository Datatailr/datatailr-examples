import json
from dataclasses import asdict, replace
from datetime import datetime, timezone

import pytest

import valuation_desk
from valuation_desk.common.dcf import Assumptions, Inputs
from valuation_desk.common.models import ModelRegistry
from valuation_desk.common.store import MemoryStore

BASE = Assumptions(0.10, 0.20, 0.25, 0.03, 0.04, 0.0, 0.10, 0.02, years=1)
CO = Inputs("TEST", 2025, revenue=1000.0, net_debt=425.0, shares=100.0)
FOLDER = "valuation-desk/dev/models/cat-base/"


def registry_record(version, wacc):
    """Return the JSON text of a CAT base record with this version and this WACC."""
    return json.dumps({
        "name": "CAT base", "version": version, "ticker": "CAT",
        "assumptions": asdict(replace(BASE, wacc=wacc)), "inputs": asdict(CO),
        "note": "", "author": "x", "created_at": "2026-12-21T09:30:00Z", "engine": "1.0.0",
    })


@pytest.fixture
def store():
    return MemoryStore()


@pytest.fixture
def registry(store):
    return ModelRegistry(store, clock=lambda: datetime(2026, 12, 21, 9, 30, tzinfo=timezone.utc))


def test_publish_numbers_the_versions(registry):
    v1 = registry.publish("CAT base", "CAT", BASE, CO, "first", "ana")
    v2 = registry.publish("CAT base", "CAT", replace(BASE, wacc=0.09), CO, "lower WACC", "ben")
    assert (v1.version, v2.version, v2.engine) == (1, 2, valuation_desk.__version__)
    assert [(v.version, v.author, v.note) for v in registry.versions("cat  BASE")] == [(1, "ana", "first"), (2, "ben", "lower WACC")]
    assert registry.get("CAT base").version == 2 and registry.get("CAT base", 1).assumptions["wacc"] == 0.10


def test_same_assumptions_do_not_make_a_new_version(registry):
    registry.publish("CAT base", "CAT", BASE, CO, "first", "ana")
    again = registry.publish("CAT base", "CAT", BASE, CO, "typed again", "ana")
    assert again.version == 1 and len(registry.versions("CAT base")) == 1


def test_a_taken_version_number_is_not_overwritten(registry, store):
    registry.publish("CAT base", "CAT", BASE, CO, "first", "ana")
    store.put_text("valuation-desk/dev/models/cat-base/v0002.json", registry_record(version=2, wacc=0.07))
    assert registry.publish("CAT base", "CAT", replace(BASE, wacc=0.09), CO, "", "ben").version == 3


def test_unknown_model_and_version(registry):
    with pytest.raises(ValueError, match="There is no model named Nope."):
        registry.get("Nope")
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    with pytest.raises(ValueError, match="CAT base has no version 7. The newest is 1."):
        registry.get("CAT base", 7)


def test_names(registry):
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana"); registry.publish("AAPL bull", "AAPL", BASE, CO, "", "ana")
    assert registry.names() == ["AAPL bull", "CAT base"]


def test_recalculation_publishes_one_version(registry, store):
    """Excel calls publish_model on every recalculation. Many calls make one file."""
    for _ in range(25):
        registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    assert store.list(FOLDER) == [FOLDER + "v0001.json"]


def test_same_assumptions_write_nothing_and_return_the_newest_as_it_is(registry, store):
    first = registry.publish("CAT base", "CAT", BASE, CO, "first", "ana")
    before = store.get_text(FOLDER + "v0001.json")
    again = registry.publish(" cat base ", " cat ", BASE, CO, "other note", "ben")
    assert again == first and again.note == "first" and again.author == "ana"
    assert store.get_text(FOLDER + "v0001.json") == before


def test_going_back_to_old_assumptions_after_a_change_makes_a_new_version(registry):
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    registry.publish("CAT base", "CAT", replace(BASE, wacc=0.09), CO, "", "ana")
    assert registry.publish("CAT base", "CAT", BASE, CO, "", "ana").version == 3


def test_different_inputs_or_ticker_make_a_new_version(registry):
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    assert registry.publish("CAT base", "CAT", BASE, replace(CO, shares=90.0), "", "ana").version == 2
    assert registry.publish("CAT base", "DE", BASE, replace(CO, shares=90.0), "", "ana").version == 3


def test_record_fields_and_formats(registry, store):
    registry.publish("  CAT base ", " cat ", BASE, CO, "first", "ana")
    record = json.loads(store.get_text(FOLDER + "v0001.json"))
    assert record == {
        "name": "CAT base", "version": 1, "ticker": "CAT",
        "assumptions": asdict(BASE), "inputs": asdict(CO),
        "note": "first", "author": "ana", "created_at": "2026-12-21T09:30:00Z",
        "engine": valuation_desk.__version__,
    }


def test_the_environment_is_part_of_the_path(store):
    registry = ModelRegistry(store, environment="prod")
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    assert store.exists("valuation-desk/prod/models/cat-base/v0001.json")


def test_the_default_clock_gives_utc_text(store):
    version = ModelRegistry(store).publish("CAT base", "CAT", BASE, CO, "", "ana")
    assert version.created_at.endswith("Z") and len(version.created_at) == 20


def test_names_use_the_first_version_and_ignore_case(registry):
    registry.publish("cat base", "CAT", BASE, CO, "", "ana")
    registry.publish("CAT  Base", "CAT", replace(BASE, wacc=0.09), CO, "", "ana")
    registry.publish("beta", "CAT", BASE, CO, "", "ana")
    assert registry.names() == ["beta", "cat base"]


def test_a_blank_name_is_refused(registry):
    for call in (lambda: registry.publish("  ", "CAT", BASE, CO, "", "ana"),
                 lambda: registry.versions(""), lambda: registry.get(" ")):
        with pytest.raises(ValueError, match="Type a name for the model."):
            call()


def test_versions_of_an_unknown_model_is_empty(registry):
    assert registry.versions("Nope") == []


def test_a_negative_version_is_refused_like_a_missing_one(registry):
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    with pytest.raises(ValueError, match="CAT base has no version -1. The newest is 1."):
        registry.get("CAT base", -1)


def test_a_damaged_file_gives_a_plain_sentence(registry, store):
    store.put_text(FOLDER + "v0001.json", "{not json")
    with pytest.raises(ValueError, match="The model file valuation-desk/dev/models/cat-base/v0001.json is damaged. Ask an administrator to remove it."):
        registry.get("CAT base")
    store.put_text(FOLDER + "v0001.json", json.dumps({"name": "CAT base"}))
    with pytest.raises(ValueError, match="is damaged"):
        registry.versions("CAT base")
