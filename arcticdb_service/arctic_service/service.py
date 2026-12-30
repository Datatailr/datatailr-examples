"""A single writer per ArcticDB store. Large frames should be read by date range."""

import json
import os
import socket
import subprocess
import sys
import threading
from contextlib import contextmanager
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from arctic_service.arctic_client import MAX_WRITE_ROWS
from arctic_service.settings import has_access, live_libraries, storage_bucket

PAGE_SIZE = 1000
Name = Annotated[str, Path(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,99}$")]


class Batch(BaseModel):
    rows: list[dict[str, str | float | int | bool | None]] = Field(min_length=1, max_length=MAX_WRITE_ROWS)


class RetentionRequest(BaseModel):
    apply: bool = Field(default=False, strict=True)
    libraries: list[str] | None = None


def make_app(db, owner, gateway):
    import pandas as pd
    import polars as pl
    from arcticdb.exceptions import (
        ArcticDbNotYetImplemented,
        NoDataFoundException,
        NoSuchVersionException,
        SchemaException,
    )

    def authorize(request: Request):
        # The platform verifies the signed header before forwarding a request.
        if owner is None:  # Local demonstration on loopback only.
            return
        try:
            identity = json.loads(request.headers.get("x-datatailr-user", "null"))
        except ValueError as exc:
            raise HTTPException(403, "Invalid identity") from exc
        name = identity.get("name") if isinstance(identity, dict) else None
        if (
            not isinstance(name, str)
            or not name
            or not has_access(name, owner, write=request.method == "POST")
        ):
            raise HTTPException(403, "Access denied")
        return name

    app = FastAPI(title="ArcticDB")
    routes = APIRouter(dependencies=[Depends(authorize)])
    writer = threading.Lock()
    live = live_libraries()

    @app.get("/health", response_class=PlainTextResponse)
    def health():
        if gateway.poll() is not None:
            raise HTTPException(503, "Storage gateway stopped")
        return "OK\n"

    @routes.get("/")
    def catalog():
        return {"libraries": sorted(db.list_libraries())}

    def existing(name):
        if not db.has_library(name):
            raise HTTPException(404, "Unknown library")
        return db[name]

    @routes.get("/libraries/{library}")
    def symbols(library: Name):
        return sorted(existing(library).list_symbols())

    @routes.get("/libraries/{library}/{symbol}")
    def read(
        library: Name,
        symbol: Name,
        version: int | None = None,
        start: str | None = None,
        end: str | None = None,
        page: Annotated[int | None, Query(ge=0)] = None,
    ):
        """Read an inclusive UTC interval or a page counting back from the newest rows."""
        if library in live:
            # Keep an in-flight page read from racing the pruning of its version.
            with writer:
                return read_rows(library, symbol, version, start, end, page)
        return read_rows(library, symbol, version, start, end, page)

    def read_rows(library, symbol, version, start, end, page):
        lib = existing(library)
        try:
            bounds = tuple(pd.to_datetime(t, format="ISO8601", utc=True) if t else None for t in (start, end))
            if start and end and bounds[0] > bounds[1]:
                raise ValueError("Reversed interval")
        except ValueError as exc:
            raise HTTPException(422, "Invalid ISO date range") from exc
        try:
            if page is None:
                item = lib.read(
                    symbol, as_of=version, date_range=bounds if start or end else None, output_format="polars"
                )
                total = len(item.data)
            else:
                if start or end:
                    raise HTTPException(422, "Choose a page or a date range")
                # Pin the row count and slice to the same version during concurrent appends.
                selected = lib.read_metadata(symbol, as_of=version).version
                total = lib.get_description(symbol, as_of=selected).row_count
                stop = total - page * PAGE_SIZE
                if stop <= 0:
                    raise HTTPException(404, "Unknown page")
                item = lib.read(
                    symbol, as_of=selected, row_range=(max(0, stop - PAGE_SIZE), stop), output_format="polars"
                )
        except (NoDataFoundException, NoSuchVersionException) as exc:
            raise HTTPException(404, "Unknown symbol or version") from exc
        frame = item.data.with_columns(pl.col("ts").dt.strftime("%+")).fill_nan(None)
        return {
            "version": item.version,
            "versions": (
                sorted((key.version for key in lib.list_versions(symbol)), reverse=True)[:100]
                if library in live and page is not None and version is None
                else None
            ),
            "total": total,
            "page_size": PAGE_SIZE if page is not None else None,
            "columns": list(frame.columns),
            "rows": frame.to_dicts(),
        }

    @routes.post("/libraries/{library}/{symbol}")
    def write(
        library: Name, symbol: Name, batch: Batch, mode: Literal["create", "append", "replace"] = "create"
    ):
        """Create a symbol, append strictly newer rows or write a new full version."""
        if not all(isinstance(row.get("ts"), str) and len(row) > 1 for row in batch.rows):
            raise HTTPException(422, "Include ts and at least one value per row")
        try:
            frame = pl.from_dicts(batch.rows, infer_schema_length=None)
            # ArcticDB indexes the first column. Preserve ns precision across JSON round trips.
            times = frame["ts"].str.to_datetime(format="%+", time_unit="ns", time_zone="UTC")
            frame = frame.select(times, pl.exclude("ts"))
        except pl.exceptions.PolarsError as exc:
            raise HTTPException(422, "Use ISO timestamps with an offset and consistent column types") from exc
        if not times.is_sorted():
            raise HTTPException(422, "Rows must be ordered by timestamp")
        if any(series.is_infinite().any() for series in frame if series.dtype.is_float()):
            raise HTTPException(422, "Infinite values are unsupported")
        with writer:
            if library in live and mode == "replace":
                raise HTTPException(409, "Live feeds only support create and append")
            lib = existing(library) if mode == "append" else db.get_library(library, create_if_missing=True)
            present = lib.has_symbol(symbol)
            if present and mode == "create":
                raise HTTPException(409, "Symbol exists. Choose append or replace explicitly.")
            if mode == "append":
                if not present:
                    raise HTTPException(404, "Unknown symbol")
                if times.cast(pl.Int64)[0] <= lib.get_description(symbol).date_range[1].value:
                    raise HTTPException(409, "Append overlaps existing data")
            try:
                save = lib.append if mode == "append" else lib.write
                result = save(symbol, frame, index_column=True)
            except (SchemaException, ArcticDbNotYetImplemented) as exc:
                raise HTTPException(422, "Unsupported column type or incompatible schema") from exc
        return {"library": library, "symbol": symbol, "version": result.version, "rows_written": len(frame)}

    @routes.post("/retention")
    def retention(policy: RetentionRequest, caller: Annotated[str | None, Depends(authorize)]):
        from arctic_service.retention import retain_live

        if caller != owner:
            raise HTTPException(403, "Only the owner can manage retention")
        if policy.apply and (not live or sorted(policy.libraries or []) != live):
            raise HTTPException(409, "Confirm the exact live library list configured on the service")
        with writer:
            return retain_live(db, live, apply=policy.apply)

    app.include_router(routes)
    return app


@contextmanager
def storage(bucket, local_dir=None, *, seed=True):
    """Keep native S3 requests and the gateway in separate Python processes."""
    import arcticdb

    env = dict(os.environ, ARCTIC_BUCKET=bucket, ARCTIC_LOCAL_DIR=local_dir or "")
    # Use an inherited listening socket to avoid connecting to an unrelated server.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        listener.listen()
        fd = listener.fileno()
        gateway = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "arctic_service.gateway.app:gateway_app",
                "--factory",
                "--fd",
                str(fd),
                "--no-access-log",
                "--log-level",
                "warning",
            ],
            env=env,
            pass_fds=(fd,),
        )
    try:
        # Dummy credentials are only used on the private loopback connection.
        uri = f"s3://127.0.0.1:{bucket}?port={port}&region=us-east-1&access=local&secret=local&use_virtual_addressing=false"
        db = arcticdb.Arctic(uri)
        if seed and not db.list_libraries():
            from arctic_service import sample

            demo = db.create_library(sample.LIBRARY)
            frame = sample.prices()
            demo.write(sample.SYMBOL, frame[: sample.SPLIT], index_column=True)
            demo.append(sample.SYMBOL, frame[sample.SPLIT :], index_column=True)
        yield db, gateway
    finally:
        gateway.terminate()
        try:
            gateway.wait(timeout=10)
        except subprocess.TimeoutExpired:
            gateway.kill()
            gateway.wait()


def main(port):
    import uvicorn

    owner = os.environ["ARCTIC_OWNER"]
    environment = os.environ["DATATAILR_JOB_ENVIRONMENT"]
    bucket = storage_bucket(os.environ["ARCTIC_PREFIX"], environment)
    with storage(bucket, seed=environment == "dev" and os.environ.get("ARCTIC_SEED") == "1") as (db, gateway):
        uvicorn.run(make_app(db, owner, gateway), host="0.0.0.0", port=int(port))


if __name__ == "__main__":
    import uvicorn

    with storage("arctic-demo", local_dir=".local-store") as (db, gateway):
        uvicorn.run(make_app(db, None, gateway), host="127.0.0.1", port=8100)
