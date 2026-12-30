"""Read-only explorer. Only the app server talks to the private service."""

import os
from pathlib import Path

import requests
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, PlainTextResponse

from arctic_service.arctic_client import ArcticClient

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
def data(library: str, symbol: str, version: int | None = None, page: int = Query(0, ge=0)):
    try:
        return client().read_page(library, symbol, version=version, page=page)
    except ValueError as exc:
        raise HTTPException(422, "Invalid name") from exc
    except requests.HTTPError as exc:
        if exc.response.status_code == 404:
            raise HTTPException(404, "Version or page unavailable") from exc
        raise
