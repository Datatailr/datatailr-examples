"""Shared test fixtures."""

import pytest

from valuation_desk.common.store import LocalDirStore, MemoryStore


@pytest.fixture(params=["memory", "local"])
def store(request, tmp_path):
    """Each store class runs the same tests."""
    return MemoryStore() if request.param == "memory" else LocalDirStore(tmp_path)
