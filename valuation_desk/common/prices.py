"""Share prices. The example uses a dated snapshot file, and a provider can replace it.

SEC filings hold no share prices, so a price comes from another source. A source of prices
follows the PriceProvider protocol. A FactSet provider, for example, can follow it later.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Protocol

SNAPSHOT = Path(__file__).parent / "sample_data" / "prices.json"


class PriceProvider(Protocol):
    """A source of share prices."""

    def price(self, ticker: str) -> float: ...

    def as_of(self) -> str:
        """Return the date of the prices as ISO text, for example 2026-12-18."""
        ...


class SnapshotPrices:
    """Daily close prices that are read from a JSON file of the template."""

    def __init__(self, path: Path = SNAPSHOT) -> None:
        self._data = json.loads(Path(path).read_text(encoding="utf-8"))

    def price(self, ticker: str) -> float:
        """Return the price of a ticker. The case and the spaces around it do not matter."""
        key = ticker.strip().upper()
        prices = self._data["prices"]
        if key not in prices:
            raise ValueError(f"No snapshot price for {key}. Type the price in the cell.")
        return float(prices[key])

    def as_of(self) -> str:
        """Return the date of the snapshot as ISO text."""
        return self._data["as_of"]
