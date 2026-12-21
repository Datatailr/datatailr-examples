from pathlib import Path

from valuation_desk.common import store as store_module
from valuation_desk.common.store import BlobStore, LocalDirStore, default_store


def test_store_round_trip(store):
    assert store.get_text("valuation-desk/dev/a.json") is None
    store.put_text("valuation-desk/dev/a.json", "{}")
    store.put_text("valuation-desk/dev/sub/b.json", "[]")
    assert store.get_text("valuation-desk/dev/a.json") == "{}"
    assert store.exists("valuation-desk/dev/sub/b.json")
    assert store.list("valuation-desk/dev/") == [
        "valuation-desk/dev/a.json",
        "valuation-desk/dev/sub/b.json",
    ]


def test_store_overwrites_a_name(store):
    store.put_text("valuation-desk/dev/a.json", "1")
    store.put_text("valuation-desk/dev/a.json", "2")
    assert store.get_text("valuation-desk/dev/a.json") == "2"


def test_store_list_filters_by_prefix(store):
    store.put_text("valuation-desk/dev/a.json", "1")
    store.put_text("valuation-desk/prod/a.json", "2")
    assert store.list("valuation-desk/prod/") == ["valuation-desk/prod/a.json"]
    assert store.list("valuation-desk/none/") == []


def test_store_exists_is_false_for_a_missing_name(store):
    assert not store.exists("valuation-desk/dev/missing.json")


def test_default_store_is_local_outside_datatailr(monkeypatch, tmp_path):
    monkeypatch.delenv("DATATAILR_JOB_NAME", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    result = default_store()
    assert isinstance(result, LocalDirStore)
    assert result.root == tmp_path / ".valuation_desk"


def test_default_store_is_blob_inside_datatailr(monkeypatch):
    monkeypatch.setenv("DATATAILR_JOB_NAME", "Valuation Desk Tools")
    monkeypatch.setattr(store_module, "BlobStore", lambda: "blob")
    assert default_store() == "blob"
    assert BlobStore is not None
