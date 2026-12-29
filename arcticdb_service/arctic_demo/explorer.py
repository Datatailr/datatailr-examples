"""Read-only explorer. Only the app server talks to the private service."""

import os
from pathlib import Path

import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, PlainTextResponse

from arctic_demo.client import ArcticClient

app = FastAPI(title="ArcticDB Explorer")


def client():
    return ArcticClient(local=not bool(os.getenv("DATATAILR_JOB_NAME")))


@app.exception_handler(requests.RequestException)
async def service_error(request, exc):
    return PlainTextResponse("Cannot read the service. Check that ArcticDB is running.", status_code=502)


@app.get("/health")
def health():
    return PlainTextResponse("OK\n")


@app.get("/")
def index():
    return FileResponse(Path(__file__).with_name("explorer.html"))


@app.get("/catalog")
def libraries():
    return client().libraries()


@app.get("/catalog/{library}")
def symbols(library: str):
    try:
        return client().symbols(library)
    except ValueError as exc:
        raise HTTPException(422, "Invalid library") from exc


@app.get("/catalog/{library}/{symbol}")
def data(library: str, symbol: str, version: int | None = None):
    try:
        frame = client().read(library, symbol, version=version)
    except ValueError as exc:
        raise HTTPException(422, "Invalid name") from exc
    except requests.HTTPError as exc:
        if exc.response.status_code == 404:
            raise HTTPException(404, "Version unavailable") from exc
        raise
    rows = frame.tail(1000).reset_index()
    rows["ts"] = rows.ts.map(lambda ts: ts.isoformat())
    return {
        "version": frame.attrs["version"],
        "total": len(frame),
        "rows": rows.astype(object).where(rows.notna(), None).to_dict("records"),
    }
