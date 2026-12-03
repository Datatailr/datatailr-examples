"""Where the desk keeps its files: Datatailr blob storage, or a local folder on a laptop.

Every value is JSON. A key is a full path such as `ore-desk/book.json`.
"""

import json
import os
import tempfile
from pathlib import Path
from typing import Any, Protocol

LOCAL_FOLDER = ".ore_desk_data"


class Store(Protocol):
    def get_json(self, key: str) -> Any | None: ...

    def put_json(self, key: str, value: Any) -> None: ...

    def ls(self, prefix: str) -> list[str]: ...


class BlobStore:
    """Datatailr blob storage, shared by every job on the platform."""

    def __init__(self) -> None:
        from datatailr import Blob

        self._blob = Blob()

    def get_json(self, key: str) -> Any | None:
        return json.loads(self._blob.get(key)) if self._blob.exists(key) else None

    def put_json(self, key: str, value: Any) -> None:
        self._blob.put(key, json.dumps(value))

    def ls(self, prefix: str) -> list[str]:
        items = self._blob.ls(prefix, recursive=True) or []  # the SDK gives None for no output
        return sorted(item["name"] for item in items if item.get("is_file", True))


class LocalStore:
    """A folder on disk, for a run on a laptop and for tests."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def get_json(self, key: str) -> Any | None:
        path = self.root / key
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None

    def put_json(self, key: str, value: Any) -> None:
        """Write a temporary file, then rename it: a reader gets the old value or the new one."""
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
        try:
            with os.fdopen(handle, "w", encoding="utf-8") as file:
                json.dump(value, file)
            os.replace(temporary, path)
        except Exception:
            os.unlink(temporary)
            raise

    def ls(self, prefix: str) -> list[str]:
        names = (p.relative_to(self.root).as_posix() for p in self.root.rglob("*") if p.is_file())
        return sorted(name for name in names if name.startswith(prefix) and not name.endswith(".tmp"))


def default_store() -> Store:
    """Blob storage inside a Datatailr job, a local folder on a laptop.

    The variable ORE_DESK_STORE forces one of them: `blob` or `local`.
    """
    choice = os.environ.get("ORE_DESK_STORE", "").lower()
    if choice == "blob" or (choice != "local" and os.environ.get("DATATAILR_JOB_TYPE")):
        return BlobStore()
    return LocalStore(LOCAL_FOLDER)
