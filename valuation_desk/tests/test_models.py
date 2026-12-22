import json
import re
from dataclasses import asdict, replace
from datetime import datetime, timezone

import pytest

import valuation_desk
from valuation_desk.common.dcf import Assumptions, Inputs, assumptions_from_record
from valuation_desk.common.models import ModelRegistry
from valuation_desk.common.store import MemoryStore

BASE = Assumptions(0.10, 0.20, 0.25, 0.03, 0.04, 0.0, 0.10, 0.02, years=1)
CO = Inputs("TEST", 2025, revenue=1000.0, net_debt=425.0, shares=100.0)
FOLDER = "valuation-desk/dev/models/cat-base/"


def registry_record(version, wacc, **changes):
    """Return the JSON text of a CAT base record with this version and this WACC."""
    record = {
        "name": "CAT base", "version": version, "ticker": "CAT",
        "assumptions": asdict(replace(BASE, wacc=wacc)), "inputs": asdict(CO),
        "value_per_share": 15.0,
        "note": "", "author": "x", "created_at": "2026-12-21T09:30:00Z", "engine": "1.0.0",
    }
    record.update(changes)
    return json.dumps(record)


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


def test_a_recalculation_reads_one_version_file_when_the_newest_matches(registry, store, monkeypatch):
    for wacc in (0.09, 0.11, 0.12, 0.13):
        registry.publish("CAT base", "CAT", replace(BASE, wacc=wacc), CO, "", "ana")
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    assert len(registry.versions("CAT base")) == 5
    reads = []
    original = store.get_text
    monkeypatch.setattr(store, "get_text", lambda name: reads.append(name) or original(name))
    assert registry.publish("CAT base", "CAT", BASE, CO, "", "ana").version == 5
    assert reads == [FOLDER + "v0005.json"]


def test_going_back_to_old_assumptions_returns_the_old_version(registry):
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    registry.publish("CAT base", "CAT", replace(BASE, wacc=0.09), CO, "", "ana")
    assert registry.publish("CAT base", "CAT", BASE, CO, "", "ana").version == 1
    assert len(registry.versions("CAT base")) == 2


def test_two_publish_cells_that_alternate_make_two_versions(registry, store):
    """Two cells with one name recalculate in turn. They must not create versions without end."""
    other = replace(BASE, wacc=0.09)
    numbers = [registry.publish("CAT base", "CAT", a, CO, "", "ana").version
               for a in (BASE, other) * 3]
    assert numbers == [1, 2, 1, 2, 1, 2]
    assert store.list(FOLDER) == [FOLDER + "v0001.json", FOLDER + "v0002.json"]


def test_the_newest_matching_version_is_returned(registry, store):
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    store.put_text(FOLDER + "v0002.json", registry_record(version=2, wacc=0.10))
    registry.publish("CAT base", "CAT", replace(BASE, wacc=0.09), CO, "", "ana")
    assert registry.publish("CAT base", "CAT", BASE, CO, "", "ana").version == 2


def test_publish_stores_the_value_per_share(registry, store):
    version = registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    assert version.value_per_share == pytest.approx(15.0)
    assert json.loads(store.get_text(FOLDER + "v0001.json"))["value_per_share"] == pytest.approx(15.0)
    assert registry.get("CAT base", 1).value_per_share == pytest.approx(15.0)


def test_assumptions_that_cannot_be_valued_are_not_published(registry, store):
    with pytest.raises(ValueError, match="^WACC must be greater than terminal growth.$"):
        registry.publish("CAT base", "CAT", replace(BASE, wacc=0.01, terminal_growth=0.025), CO,
                         "", "ana")
    assert store.list(FOLDER) == []


def test_a_record_without_a_field_that_has_a_default_still_matches(registry, store):
    """A later engine adds a field with a default. The old record must not cause a new version."""
    record = json.loads(registry_record(version=1, wacc=0.10))
    del record["assumptions"]["years"]
    store.put_text(FOLDER + "v0001.json", json.dumps(record))
    assert registry.publish("CAT base", "CAT", replace(BASE, years=5), CO, "", "ana").version == 1
    assert store.list(FOLDER) == [FOLDER + "v0001.json"]


NEWER = ("CAT base v1 was published by engine 2.0.0. This add-in runs "
         f"{valuation_desk.__version__}. Ask an administrator to deploy the newer add-in.")


@pytest.mark.parametrize("change", [
    {"assumptions": {**asdict(BASE), "beta": 1.1}},
    {"inputs": {**asdict(CO), "sector": "machinery"}},
    {"currency": "USD"},
])
def test_a_record_of_a_newer_engine_gets_one_sentence(registry, store, change):
    store.put_text(FOLDER + "v0001.json", registry_record(version=1, wacc=0.10, engine="2.0.0",
                                                          **change))
    for call in (lambda: registry.get("CAT base", 1), lambda: registry.versions("CAT base"),
                 lambda: registry.publish("CAT base", "CAT", BASE, CO, "", "ana")):
        with pytest.raises(ValueError, match=f"^{re.escape(NEWER)}$"):
            call()


def test_a_record_with_damaged_assumptions_is_damaged(registry, store):
    record = json.loads(registry_record(version=1, wacc=0.10))
    del record["assumptions"]["wacc"]
    store.put_text(FOLDER + "v0001.json", json.dumps(record))
    with pytest.raises(ValueError, match="v0001.json is damaged. Ask an administrator to remove it."):
        registry.get("CAT base")
    store.put_text(FOLDER + "v0001.json", registry_record(version=1, wacc=0.10, value_per_share="x"))
    with pytest.raises(ValueError, match="v0001.json is damaged."):
        registry.get("CAT base")


def test_names_compare_the_version_number_not_the_text(registry, store):
    store.put_text(FOLDER + "v2.json", registry_record(version=2, wacc=0.10, name="CAT base"))
    store.put_text(FOLDER + "v10.json", registry_record(version=10, wacc=0.09, name="cat BASE"))
    assert registry.names() == ["CAT base"]


def test_a_name_in_another_script_is_kept(registry, store):
    version = registry.publish("Модель Ω 1", "CAT", BASE, CO, "", "ana")
    assert version.name == "Модель Ω 1"
    assert store.exists("valuation-desk/dev/models/модель-ω-1/v0001.json")
    assert [v.version for v in registry.versions("модель ω 1")] == [1]


def test_different_inputs_or_ticker_make_a_new_version(registry):
    registry.publish("CAT base", "CAT", BASE, CO, "", "ana")
    assert registry.publish("CAT base", "CAT", BASE, replace(CO, shares=90.0), "", "ana").version == 2
    assert registry.publish("CAT base", "DE", BASE, replace(CO, shares=90.0), "", "ana").version == 3


def test_record_fields_and_formats(registry, store):
    registry.publish("  CAT base ", " cat ", BASE, CO, "first", "ana")
    record = json.loads(store.get_text(FOLDER + "v0001.json"))
    assert record == {
        "name": "CAT base", "version": 1, "ticker": "CAT",
        "assumptions": asdict(BASE), "inputs": asdict(CO), "value_per_share": pytest.approx(15.0),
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


def engine_1_0_0_record():
    """Return the JSON text of a record as engine 1.0.0 saved it, without exit_multiple."""
    record = json.loads(registry_record(version=1, wacc=0.10, value_per_share=12.5))
    del record["assumptions"]["exit_multiple"]
    return json.dumps(record)


def test_a_record_of_engine_1_0_0_loads_with_the_growth_method(registry, store):
    store.put_text(FOLDER + "v0001.json", engine_1_0_0_record())
    record = registry.get("CAT base", 1)
    assert assumptions_from_record(record.assumptions).exit_multiple == 0.0


def test_the_same_content_matches_a_record_of_engine_1_0_0(registry, store):
    before = engine_1_0_0_record()
    store.put_text(FOLDER + "v0001.json", before)
    assert registry.publish("CAT base", "CAT", BASE, CO, "", "ana").version == 1
    assert store.list(FOLDER) == [FOLDER + "v0001.json"]
    assert store.get_text(FOLDER + "v0001.json") == before
    changed = replace(BASE, exit_multiple=10.0)
    assert registry.publish("CAT base", "CAT", changed, CO, "", "ana").version == 2


def test_a_record_of_engine_1_0_0_keeps_its_value(registry, store):
    """The stored number is not one that the DCF gives, so a new calculation would show."""
    store.put_text(FOLDER + "v0001.json", engine_1_0_0_record())
    assert registry.get("CAT base", 1).value_per_share == 12.5
