"""Exercise a synthetic options day and a two-pass backtest. Use a disposable test store."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter
from uuid import uuid4

import numpy as np
import pandas as pd

from arctic_service.arctic_client import ArcticClient
from arctic_service.backtest import SECTIONS, flatten_positions, restore_positions


def strikes(start):
    strike = np.arange(start, start + 250)
    return pd.DataFrame(
        {"strike": strike, "cp": "C", "price": (1000 - strike) / 100},
        index=pd.DatetimeIndex([pd.Timestamp("2025-01-02T15:00Z")] * len(strike), name="ts"),
    )


def benchmark(db):
    library = "benchmark_" + uuid4().hex
    print(f"Writing synthetic data to {library}", flush=True)
    started = perf_counter()
    with ThreadPoolExecutor(max_workers=4) as pool:
        for product in range(10):
            for expiry in range(12):
                symbol = f"P{product}_M{expiry}"
                parts = list(pool.map(strikes, range(0, 1000, 250)))
                saved = db.write_partitions(library, symbol, parts, keys=["strike", "cp"])
                assert saved["rows_written"] == 1000
    written = perf_counter()
    expected = pd.concat(parts)
    for symbol in db.symbols(library):
        pd.testing.assert_frame_equal(db.read(library, symbol, version=0), expected)
    assert len(db.symbols(library)) == 120
    print(
        f"120,000 options across 120 symbols. Write {written - started:.2f}s, read and check {perf_counter() - written:.2f}s"
    )

    days = pd.DataFrame(
        [
            [
                [{"contract": "F1", "size": -2}],
                [{"contract": "O1", "strike": k, "cp": "C", "size": 1, "price": 1.5} for k in range(i % 6)],
                [{"contract": "F1", "size": -2 + i % 4}],
            ]
            for i in range(1000)
        ],
        columns=SECTIONS,
        index=pd.bdate_range("2020-01-01", periods=1000, tz="UTC", name="ts"),
    )
    flat = flatten_positions(days)
    for codec in (None, "zstd"):
        size = len(flat.to_parquet(engine="pyarrow", compression=codec))
        print(f"Parquet comparison ({codec or 'uncompressed'}), {size:,} bytes")
    started = perf_counter()
    saved = db.write(library, "positions", flat)
    written = perf_counter()
    result = restore_positions(db.read(library, "positions", version=saved["version"]))
    pd.testing.assert_frame_equal(result, days, check_freq=False)
    print(
        f"1,000 backtest days. Write {written - started:.2f}s, reconstruct and check {perf_counter() - written:.2f}s"
    )
    pnl = pd.DataFrame(
        {"positions_version": saved["version"], "final_pnl": np.arange(len(days))}, index=days.index
    )
    db.write(library, "pnl", pnl)
    pd.testing.assert_frame_equal(db.read(library, "pnl"), pnl, check_freq=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dev", action="store_true", help="Write a new benchmark library to your DEV service"
    )
    args = parser.parse_args()
    benchmark(ArcticClient(environment="dev") if args.dev else ArcticClient(local=True))
