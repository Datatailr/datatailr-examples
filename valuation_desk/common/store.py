"""Where the desk keeps its files: Datatailr blob storage, a local folder, or memory."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Protocol


class TextStore(Protocol):
    """Text files by name. A name is a full path such as valuation-desk/dev/models/a.json."""

    def put_text(self, name: str, text: str) -> None: ...

    def get_text(self, name: str) -> str | None: ...

    def list(self, prefix: str) -> list[str]: ...

    def exists(self, name: str) -> bool: ...


class BlobStore:
    """Datatailr blob storage, shared by every job on the platform."""

    def __init__(self) -> None:
        from datatailr import Blob

        self._blob = Blob()

    def put_text(self, name: str, text: str) -> None:
        self._blob.put(name, text)

    def get_text(self, name: str) -> str | None:
        return self._blob.get(name).decode("utf-8") if self._blob.exists(name) else None

    def list(self, prefix: str) -> list[str]:
        items = self._blob.ls(prefix, recursive=True) or []  # the SDK gives None for no output
        return sorted(item["name"] for item in items if item.get("is_file", True))

    def exists(self, name: str) -> bool:
        return bool(self._blob.exists(name))


class LocalDirStore:
    """A folder on disk, for running the desk on a laptop without Datatailr."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def put_text(self, name: str, text: str) -> None:
        """Write a temporary file, then rename it. A reader gets the old text or the new one."""
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.",
                                             suffix=".tmp")
        try:
            with os.fdopen(handle, "w", encoding="utf-8") as file:
                file.write(text)
            os.replace(temporary, path)
        except Exception:
            os.unlink(temporary)
            raise

    def get_text(self, name: str) -> str | None:
        path = self.root / name
        return path.read_text(encoding="utf-8") if path.is_file() else None

    def list(self, prefix: str) -> list[str]:
        names = (p.relative_to(self.root).as_posix() for p in self.root.rglob("*")
                 if p.is_file() and not p.name.endswith(".tmp"))
        return sorted(name for name in names if name.startswith(prefix))

    def exists(self, name: str) -> bool:
        return (self.root / name).is_file()


class MemoryStore:
    """A dict, for tests."""

    def __init__(self) -> None:
        self._texts: dict[str, str] = {}

    def put_text(self, name: str, text: str) -> None:
        self._texts[name] = text

    def get_text(self, name: str) -> str | None:
        return self._texts.get(name)

    def list(self, prefix: str) -> list[str]:
        return sorted(name for name in self._texts if name.startswith(prefix))

    def exists(self, name: str) -> bool:
        return name in self._texts


def default_store() -> TextStore:
    """Blob storage inside a Datatailr job, and a folder in the home directory elsewhere."""
    if os.environ.get("DATATAILR_JOB_NAME"):
        return BlobStore()
    return LocalDirStore(Path.home() / ".valuation_desk")
