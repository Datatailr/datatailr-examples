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

from arctic_demo import sample

PAGE_SIZE = 1000
Name = Annotated[str, Path(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,99}$")]


class Batch(BaseModel):
    rows: list[dict[str, str | float | int | bool | None]] = Field(min_length=1, max_length=50000)


def make_app(db, owner, gateway):
    import pandas as pd
    from arcticdb.exceptions import (
        ArcticDbNotYetImplemented,
        NoDataFoundException,
        NoSuchVersionException,
        SchemaException,
    )

    def check_owner(request: Request):
        # The platform verifies the signed header before forwarding a request.
        if owner is None:  # Local demonstration on loopback only.
            return
        try:
            identity = json.loads(request.headers.get("x-datatailr-user", "null"))
        except ValueError as exc:
            raise HTTPException(403, "Invalid identity") from exc
        if not isinstance(identity, dict) or identity.get("name") != owner:
            raise HTTPException(403, "Owner access required")

    app = FastAPI(title="ArcticDB")
    routes = APIRouter(dependencies=[Depends(check_owner)])
    writer = threading.Lock()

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
        lib = existing(library)
        try:
            bounds = tuple(pd.to_datetime(t, format="ISO8601", utc=True) if t else None for t in (start, end))
            if start and end and bounds[0] > bounds[1]:
                raise ValueError("Reversed interval")
        except ValueError as exc:
            raise HTTPException(422, "Invalid ISO date range") from exc
        try:
            if page is None:
                item = lib.read(symbol, as_of=version, date_range=bounds if start or end else None)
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
                item = lib.read(symbol, as_of=selected, row_range=(max(0, stop - PAGE_SIZE), stop))
        except (NoDataFoundException, NoSuchVersionException) as exc:
            raise HTTPException(404, "Unknown symbol or version") from exc
        frame = item.data.reset_index()
        frame["ts"] = frame["ts"].map(lambda value: value.isoformat())
        return {
            "version": item.version,
            "total": total,
            "page_size": PAGE_SIZE if page is not None else None,
            "columns": list(frame.columns),
            "rows": frame.astype(object).where(frame.notna(), None).to_dict("records"),
        }

    @routes.post("/libraries/{library}/{symbol}")
    def write(
        library: Name, symbol: Name, batch: Batch, mode: Literal["create", "append", "replace"] = "create"
    ):
        """Create a symbol, append strictly newer rows or write a new full version."""
        frame = pd.DataFrame(batch.rows)
        if len(frame.columns) < 2 or "ts" not in frame or not all(isinstance(t, str) for t in frame.ts):
            raise HTTPException(422, "Include ts and at least one value per row")
        try:
            frame["ts"] = pd.to_datetime(frame.ts, utc=True, format="ISO8601")
        except ValueError as exc:
            raise HTTPException(422, "Invalid timestamps") from exc
        frame = frame.set_index("ts")
        if frame.index.hasnans or not frame.index.is_monotonic_increasing:
            raise HTTPException(422, "Rows must be ordered by timestamp")
        if frame.isin([float("inf"), float("-inf")]).any().any():
            raise HTTPException(422, "Infinite values are unsupported")
        with writer:
            lib = existing(library) if mode == "append" else db.get_library(library, create_if_missing=True)
            present = lib.has_symbol(symbol)
            if present and mode == "create":
                raise HTTPException(409, "Symbol exists. Choose append or replace explicitly.")
            if mode == "append":
                if not present:
                    raise HTTPException(404, "Unknown symbol")
                if frame.index[0] <= lib.tail(symbol, 1).data.index[-1]:
                    raise HTTPException(409, "Append overlaps existing data")
            try:
                result = lib.append(symbol, frame) if mode == "append" else lib.write(symbol, frame)
            except (SchemaException, ArcticDbNotYetImplemented) as exc:
                raise HTTPException(422, "Unsupported column type or incompatible schema") from exc
        return {"library": library, "symbol": symbol, "version": result.version, "rows_written": len(frame)}

    app.include_router(routes)
    return app


@contextmanager
def storage(bucket, local_dir=None):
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
                "arctic_demo.gateway.app:gateway_app",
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
        if not db.list_libraries():
            demo = db.create_library(sample.LIBRARY)
            frame = sample.prices()
            demo.write(sample.SYMBOL, frame.iloc[: sample.SPLIT])
            demo.append(sample.SYMBOL, frame.iloc[sample.SPLIT :])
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
    with storage(os.environ["ARCTIC_BUCKET"]) as (db, gateway):
        uvicorn.run(make_app(db, owner, gateway), host="0.0.0.0", port=int(port))


if __name__ == "__main__":
    import uvicorn

    with storage("arctic-demo", local_dir=".local-store") as (db, gateway):
        uvicorn.run(make_app(db, None, gateway), host="127.0.0.1", port=8100)
