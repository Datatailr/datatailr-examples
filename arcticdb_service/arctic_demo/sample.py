"""Deterministic synthetic prices for two versions of a single time series."""

import random

import pandas as pd

LIBRARY = "market_demo"
SYMBOL = "NORTH"
SPLIT = 60


def prices():
    rng = random.Random(49)
    index = pd.bdate_range("2025-01-02", periods=90, tz="UTC", name="ts")
    rows = []
    close = 100.0
    for _ in index:
        opening = round(close + rng.gauss(0, 0.45), 2)
        close = round(opening + rng.gauss(0.18, 1.55), 2)
        rows.append(
            {
                "open": opening,
                "high": round(max(opening, close) + rng.random(), 2),
                "low": round(min(opening, close) - rng.random(), 2),
                "close": close,
                "volume": rng.randrange(10_000, 95_000),
            }
        )
    return pd.DataFrame(rows, index=index)
