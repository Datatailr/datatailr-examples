"""Deterministic synthetic prices for two versions of a single time series."""

import random
from datetime import UTC, datetime, timedelta

import polars as pl

LIBRARY = "market_demo"
SYMBOL = "NORTH"
SPLIT = 60


def prices():
    rng = random.Random(49)
    start = datetime(2025, 1, 2, tzinfo=UTC)
    rows = []
    close = 100.0
    for i in range(126):
        ts = start + timedelta(days=i)
        if ts.weekday() >= 5:
            continue
        opening = round(close + rng.gauss(0, 0.45), 2)
        close = round(opening + rng.gauss(0.18, 1.55), 2)
        rows.append(
            {
                "ts": ts,
                "open": opening,
                "high": round(max(opening, close) + rng.random(), 2),
                "low": round(min(opening, close) - rng.random(), 2),
                "close": close,
                "volume": rng.randrange(10_000, 95_000),
            }
        )
    return pl.DataFrame(rows, schema_overrides={"ts": pl.Datetime("ns", "UTC")})
