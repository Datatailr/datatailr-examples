"""The model registry: named sets of valuation assumptions with numbered versions.

A banker publishes a model by name. The registry saves each publish as one file that is never
changed, so version 1 gives the same value after version 2 exists. The record keeps the company
inputs as well as the assumptions, so an old version gives the same value after a new SEC filing.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timezone
from typing import Callable

import valuation_desk
from valuation_desk.common.dcf import Assumptions, Inputs
from valuation_desk.common.store import TextStore


@dataclass(frozen=True)
class ModelVersion:
    """One published version. The field created_at is the UTC time of the publish."""

    name: str
    version: int
    ticker: str
    assumptions: dict
    inputs: dict
    note: str
    author: str
    created_at: str  # Text such as 2026-12-21T09:30:00Z.
    engine: str  # The valuation_desk version that was running at the publish.


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class ModelRegistry:
    """Publishes and reads model versions. Files live in valuation-desk/<environment>/models/."""

    def __init__(self, store: TextStore, environment: str = "dev",
                 clock: Callable[[], datetime] = _utc_now) -> None:
        self._store = store
        self._root = f"valuation-desk/{environment}/models/"
        self._clock = clock

    def publish(self, name: str, ticker: str, assumptions: Assumptions, inputs: Inputs,
                note: str, author: str) -> ModelVersion:
        """Save a new version, or return the newest one if nothing changed.

        Excel recalculates a formula many times, so the same call must not make a new version
        each time. The note and the author do not count as a change.
        """
        name = _clean_name(name)
        ticker = ticker.strip().upper()
        assumption_values, input_values = asdict(assumptions), asdict(inputs)

        newest = self._newest(name)
        if (newest is not None and newest.ticker == ticker
                and newest.assumptions == assumption_values and newest.inputs == input_values):
            return newest

        # Read the folder again right before the write, and never overwrite a file.
        number = max(self._numbers(name), default=0) + 1
        while self._store.exists(self._path(name, number)):
            number += 1
        created = self._clock().astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        version = ModelVersion(name=name, version=number, ticker=ticker,
                               assumptions=assumption_values, inputs=input_values, note=note,
                               author=author, created_at=created,
                               engine=valuation_desk.__version__)
        self._store.put_text(self._path(name, number), json.dumps(asdict(version), indent=2))
        return version

    def versions(self, name: str) -> list[ModelVersion]:
        """Return every version of the model, oldest first. An unknown model gives an empty list."""
        name = _clean_name(name)
        return [self._load(self._path(name, number)) for number in sorted(self._numbers(name))]

    def get(self, name: str, version: int = 0) -> ModelVersion:
        """Return one version. Version 0 is the newest."""
        name = _clean_name(name)
        numbers = sorted(self._numbers(name))
        if not numbers:
            raise ValueError(f"There is no model named {name}.")
        newest = numbers[-1]
        number = newest if version == 0 else version
        if number not in numbers:
            raise ValueError(f"{name} has no version {version}. The newest is {newest}.")
        return self._load(self._path(name, number))

    def names(self) -> list[str]:
        """Return the name of each model, as typed at its first version, in alphabetical order."""
        firsts: dict[str, str] = {}
        for path in self._store.list(self._root):
            match = re.fullmatch(re.escape(self._root) + r"([^/]+)/v(\d+)\.json", path)
            if match and (match[1] not in firsts or path < firsts[match[1]]):
                firsts[match[1]] = path
        return sorted((self._load(path).name for path in firsts.values()), key=str.casefold)

    def _folder(self, name: str) -> str:
        return f"{self._root}{_slug(name)}/"

    def _path(self, name: str, number: int) -> str:
        return f"{self._folder(name)}v{number:04d}.json"

    def _numbers(self, name: str) -> list[int]:
        folder = self._folder(name)
        found = (re.fullmatch(re.escape(folder) + r"v(\d+)\.json", path)
                 for path in self._store.list(folder))
        return [int(match[1]) for match in found if match]

    def _newest(self, name: str) -> ModelVersion | None:
        numbers = self._numbers(name)
        return self._load(self._path(name, max(numbers))) if numbers else None

    def _load(self, path: str) -> ModelVersion:
        damaged = ValueError(f"The model file {path} is damaged. Ask an administrator to remove it.")
        text = self._store.get_text(path)
        try:
            record = json.loads(text) if text is not None else None
            return ModelVersion(**{f.name: record[f.name] for f in fields(ModelVersion)})
        except (ValueError, KeyError, TypeError):
            raise damaged from None


def _clean_name(name: str) -> str:
    name = name.strip()
    if not _slug(name):
        raise ValueError("Type a name for the model.")
    return name


def _slug(name: str) -> str:
    """Lower case, with each run of other characters replaced by one hyphen."""
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
