"""The model registry: named sets of valuation assumptions with numbered versions.

A banker publishes a model by name. The registry saves each publish as one file that is never
changed. The record keeps the assumptions, the company inputs and the value per share at the
publish. So an old version keeps its value after a new SEC filing and after a change of the math.
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timezone
from typing import Callable

import valuation_desk
from valuation_desk.common.dcf import (Assumptions, Inputs, NewerRecord, assumptions_from_record,
                                       inputs_from_record, run_dcf)
from valuation_desk.common.store import TextStore


@dataclass(frozen=True)
class ModelVersion:
    """One published version. The field created_at is the UTC time of the publish."""

    name: str
    version: int
    ticker: str
    assumptions: dict
    inputs: dict
    value_per_share: float  # The DCF value at the publish, from the engine that was running.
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
        """Save a new version, or return an existing one that has the same content.

        Excel recalculates a formula many times, so the same call must not make a new version
        each time. If any version has the same ticker, assumptions and inputs, the newest such
        version comes back and nothing is written. The note and the author do not count.
        The value per share is calculated before the write. Assumptions that give no value
        raise the sentence of the DCF and are not saved.
        """
        name = _clean_name(name)
        ticker = ticker.strip().upper()
        value_per_share = run_dcf(inputs, assumptions).value_per_share

        # Newest first, one file at a time. An unchanged recalculation then costs one read.
        for number in sorted(self._numbers(name), reverse=True):
            existing = self._load(self._path(name, number))
            if (existing.ticker == ticker
                    and assumptions_from_record(existing.assumptions) == assumptions
                    and inputs_from_record(existing.inputs) == inputs):
                return existing

        # Read the folder again right before the write, and never overwrite a file.
        number = max(self._numbers(name), default=0) + 1
        while self._store.exists(self._path(name, number)):
            number += 1
        created = self._clock().astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        version = ModelVersion(name=name, version=number, ticker=ticker,
                               assumptions=asdict(assumptions), inputs=asdict(inputs),
                               value_per_share=value_per_share, note=note, author=author,
                               created_at=created, engine=valuation_desk.__version__)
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
        firsts: dict[str, tuple[int, str]] = {}
        for path in self._store.list(self._root):
            match = re.fullmatch(re.escape(self._root) + r"([^/]+)/v(\d+)\.json", path)
            if match and (match[1] not in firsts or int(match[2]) < firsts[match[1]][0]):
                firsts[match[1]] = (int(match[2]), path)
        return sorted((self._load(path).name for _, path in firsts.values()), key=str.casefold)

    def _folder(self, name: str) -> str:
        return f"{self._root}{_slug(name)}/"

    def _path(self, name: str, number: int) -> str:
        return f"{self._folder(name)}v{number:04d}.json"

    def _numbers(self, name: str) -> list[int]:
        folder = self._folder(name)
        found = (re.fullmatch(re.escape(folder) + r"v(\d+)\.json", path)
                 for path in self._store.list(folder))
        return [int(match[1]) for match in found if match]

    def _load(self, path: str) -> ModelVersion:
        """Read one record. A record with a field that this engine does not know is newer."""
        damaged = ValueError(f"The model file {path} is damaged. Ask an administrator to remove it.")
        text = self._store.get_text(path)
        try:
            record = json.loads(text) if text is not None else None
            version = ModelVersion(**{f.name: record[f.name] for f in fields(ModelVersion)})
            if (isinstance(version.value_per_share, bool)
                    or not isinstance(version.value_per_share, (int, float))):
                raise damaged
            known = {f.name for f in fields(ModelVersion)}
            if any(key not in known for key in record):
                raise NewerRecord("unknown field")
            assumptions_from_record(version.assumptions)
            inputs_from_record(version.inputs)
        except NewerRecord:
            raise ValueError(
                f"{version.name} v{version.version} was published by engine {version.engine}. "
                f"This add-in runs {valuation_desk.__version__}. "
                "Ask an administrator to deploy the newer add-in.") from None
        except (ValueError, KeyError, TypeError):
            raise damaged from None
        return version


def _clean_name(name: str) -> str:
    name = name.strip()
    if not _slug(name):
        raise ValueError("Type a name for the model.")
    return name


def _slug(name: str) -> str:
    """Keep the letters and digits of any script, in lower case.

    Each run of other characters becomes one hyphen.
    """
    text = "".join(c if c.isalnum() else "-" for c in name.lower())
    return re.sub(r"-+", "-", text).strip("-")
