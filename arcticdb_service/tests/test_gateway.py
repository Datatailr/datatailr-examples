"""Local and Blob storage checks adapted from the Neon Postgres gateway tests."""

from __future__ import annotations

import time

import pytest
from fastapi.testclient import TestClient

from arctic_service.gateway.app import create_app
from arctic_service.gateway.backends import (
    DatatailrBlobBackend,
    LocalDirBackend,
    NotFound,
)


class FakeBlob:
    """Mimics ``datatailr.Blob`` with the subset the backend uses."""

    def __init__(self, silent_on_missing=False):
        self.objects: dict[str, bytes] = {}
        self.silent_on_missing = silent_on_missing

    def put_file(self, name, path):
        with open(path, "rb") as handle:
            self.objects[name] = handle.read()

    def get(self, name):
        if name not in self.objects:
            if self.silent_on_missing:
                return b""  # some versions return nothing for a missing object
            raise RuntimeError("dt blob get: object not found")
        return self.objects[name]

    def exists(self, name):
        # Deliberately unusable: the real CLI answer is plain text and the backend
        # must not depend on it.
        return "false"

    def delete(self, name):
        if name not in self.objects:
            raise RuntimeError("dt blob rm: object not found")
        del self.objects[name]

    qualified = False  # when True, names come back as blob://<bucket>/<path> like some CLI versions

    def ls(self, prefix, recursive=False, filter_by="", limit=-1, offset=0):
        assert recursive, "the backend always lists recursively"
        fmt = "blob://acme-user-data/{}" if self.qualified else "{}"
        return [
            {"name": fmt.format(name), "size": len(data), "last_modified": 1_700_000_000, "is_file": True}
            for name, data in self.objects.items()
            if name.startswith(prefix)
        ]


@pytest.fixture(params=["localdir", "datatailr"])
def backend(request, tmp_path):
    if request.param == "localdir":
        return LocalDirBackend(tmp_path / "store")
    return DatatailrBlobBackend(blob=FakeBlob(), concurrency=2)


def test_upload_download_stat_delete(backend, tmp_path):
    src = tmp_path / "src"
    src.write_bytes(b"hello")
    before = time.time() - 1

    backend.upload("arctic-demo", "a/b/c", str(src))

    info = backend.stat("arctic-demo", "a/b/c")
    assert info.size == 5
    assert info.mtime >= before or isinstance(backend, DatatailrBlobBackend)

    dst = tmp_path / "dst"
    backend.download("arctic-demo", "a/b/c", str(dst))
    assert dst.read_bytes() == b"hello"

    backend.delete("arctic-demo", "a/b/c")
    assert backend.stat("arctic-demo", "a/b/c") is None
    backend.delete("arctic-demo", "a/b/c")  # deleting a missing key is not an error


def test_download_missing_raises_not_found(backend, tmp_path):
    with pytest.raises(NotFound):
        backend.download("arctic-demo", "missing", str(tmp_path / "out"))


def test_list_is_recursive_and_sorted(backend, tmp_path):
    src = tmp_path / "src"
    src.write_bytes(b"x")
    for key in ["t/b/2", "t/a/1", "t/a/10", "u/1"]:
        backend.upload("arctic-demo", key, str(src))

    listed = backend.list("arctic-demo", "t/")
    assert [item.key for item in listed] == ["t/a/1", "t/a/10", "t/b/2"]
    assert all(item.size == 1 for item in listed)

    # A non-directory prefix lists the parent directory and filters by string prefix.
    assert [item.key for item in backend.list("arctic-demo", "t/a/1")] == ["t/a/1", "t/a/10"]
    assert backend.list("arctic-demo", "nothing/") == []


def test_datatailr_backend_maps_bucket_and_key_to_blob_paths(tmp_path):
    blob = FakeBlob()
    backend = DatatailrBlobBackend(blob=blob, concurrency=1)
    src = tmp_path / "src"
    src.write_bytes(b"data")

    backend.upload("arctic-demo", "demo/index", str(src))

    assert list(blob.objects) == ["arctic-demo/demo/index"]
    assert backend.list("arctic-demo", "demo/")[0].key == "demo/index"


def test_datatailr_backend_detects_missing_object_behind_an_empty_download(tmp_path):
    backend = DatatailrBlobBackend(blob=FakeBlob(silent_on_missing=True), concurrency=1)
    with pytest.raises(NotFound):
        backend.download("arctic-demo", "demo/state.json", str(tmp_path / "state.json"))

    # A real empty object is still returned as such.
    empty = tmp_path / "empty"
    empty.write_bytes(b"")
    backend.upload("arctic-demo", "empty", str(empty))
    backend.download("arctic-demo", "empty", str(tmp_path / "out"))
    assert (tmp_path / "out").read_bytes() == b""


def test_datatailr_backend_accepts_fully_qualified_listing_names(tmp_path):
    blob = FakeBlob()
    blob.qualified = True
    backend = DatatailrBlobBackend(blob=blob, concurrency=1)
    src = tmp_path / "src"
    src.write_bytes(b"data")
    backend.upload("arctic-demo", "a/b", str(src))
    assert backend.stat("arctic-demo", "a/b").size == 4
    assert [item.key for item in backend.list("arctic-demo", "a/")] == ["a/b"]


def test_gateway_restricts_bucket_and_supports_range_reads(backend, monkeypatch):
    monkeypatch.setenv("ARCTIC_BUCKET", "arctic-demo")
    with TestClient(create_app(backend)) as gateway:
        assert gateway.put("/other/key", content=b"data").status_code == 403
        assert gateway.get("/arctic-demo", params={"prefix": "../"}).status_code == 403
        path = "/arctic-demo/demo/index"
        assert gateway.put(path, content=b"abcdef").status_code == 200
        result = gateway.get(path, headers={"Range": "bytes=2-4"})
        assert result.status_code == 206
        assert result.content == b"cde"
        assert result.headers["Content-Range"] == "bytes 2-4/6"
        assert gateway.delete(path).status_code == 204
        assert gateway.get(path).status_code == 404
