"""The ORE Desk app: the desk page and a small JSON API behind it.

The app does not price anything. It passes each pricing request to the
ORE Desk Pricing API, and reads the book and the risk runs from the store.
It never imports ORE, so its image stays small.
"""

import html
import json
import os
from pathlib import Path
from typing import Callable

from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from ore_desk.common import book
from ore_desk.common.constants import BANNER
from ore_desk.common.store import Store, default_store
from ore_desk.common.tickets import Ticket
from ore_desk.desk_app import client
from ore_desk.desk_app.jobs import RunRefused, start_nightly_risk

STATIC = Path(__file__).with_name("static")
LATEST_KEY = "ore-desk/risk/latest.json"
PRICING_DOWN = "The pricing service is not reachable. Try again in a minute."
NOT_JSON = "The request body is not valid JSON."
PRICE_PATHS = ("/price", "/price/delta-by-month", "/price/ladder")


class AddTrade(BaseModel):
    ticket: Ticket


def user_name(request: Request) -> str:
    """The name in the x-datatailr-user header. The platform puts it there. On a laptop it is 'local'."""
    try:
        name = json.loads(request.headers.get("x-datatailr-user", "null")).get("name")
    except (ValueError, AttributeError):
        return "local"
    return name if isinstance(name, str) and name else "local"


def create_app(store: Store | None = None, start_workflow: Callable[[], str] | None = None) -> FastAPI:
    """The app. A test gives its own store and its own way to start the workflow."""
    app = FastAPI(title="ORE Desk")
    page = (STATIC / "index.html").read_text(encoding="utf-8").replace("{{banner}}", html.escape(BANNER))
    start = start_workflow or start_nightly_risk

    def the_store() -> Store:
        return store if store is not None else default_store()

    @app.exception_handler(client.PricingUnavailable)
    def pricing_down(request, error):
        return JSONResponse(status_code=503, content={"detail": PRICING_DOWN})

    @app.get("/", response_class=HTMLResponse)
    def index(request: Request) -> str:
        # the platform serves the app under /job/<env>/<name>: the links of the page start there
        root = html.escape(request.scope.get("root_path", ""))
        return page.replace("{{base}}", root + "/")

    app.mount("/static", StaticFiles(directory=STATIC), name="static")

    @app.get("/api/me")
    def me(request: Request) -> dict:
        return {"user": user_name(request), "environment": os.environ.get("DATATAILR_JOB_ENVIRONMENT", "local").lower()}

    @app.get("/api/market")
    def market():
        status, body = client.get_market()
        return JSONResponse(status_code=status, content=body)

    def make_price_route(path: str):
        async def price(request: Request):
            try:
                body = await request.json()
            except ValueError:
                return JSONResponse(status_code=422, content={"detail": NOT_JSON})
            # a blocking call: it goes to a worker thread, so that the app keeps serving
            status, answer = await run_in_threadpool(client.post, path, body)
            return JSONResponse(status_code=status, content=answer)

        return price

    for path in PRICE_PATHS:
        app.post(f"/api{path}")(make_price_route(path))

    @app.get("/api/book")
    def get_book() -> list[dict]:
        data = the_store()
        latest = data.get_json(LATEST_KEY) or {}
        prices = {row["trade_id"]: row.get("price") for row in latest.get("trades", [])}
        valid = [
            {**trade.model_dump(mode="json"), "price": prices.get(trade.trade_id), "error": None}
            for trade in book.load_book(data)
        ]
        # a saved trade that no longer passes the ticket checks: the page shows the reason and can remove it
        invalid = [{**item, "price": None} for item in book.invalid_trades(data)]
        return valid + invalid

    @app.post("/api/book")
    def add_trade(body: AddTrade, request: Request):
        # Price the ticket first. A trade that ORE cannot price must not enter the book,
        # because the nightly run then has a trade with no value.
        status, answer = client.post("/price", {"ticket": body.ticket.model_dump(mode="json")})
        if status != 200:
            return JSONResponse(status_code=status, content=answer)
        return book.add_trade(the_store(), body.ticket, user_name(request)).model_dump(mode="json")

    @app.delete("/api/book/{trade_id}")
    def remove_trade(trade_id: str):
        if not book.remove_trade(the_store(), trade_id):
            return JSONResponse(status_code=404, content={"detail": f"The book has no trade {trade_id}."})
        return {"removed": trade_id}

    @app.get("/api/risk/latest")
    def risk_latest() -> dict:
        return the_store().get_json(LATEST_KEY) or {"run_time": None}

    @app.post("/api/risk/run")
    def risk_run():
        try:
            return {"started": True, "message": start()}
        except RunRefused as refused:
            return JSONResponse(status_code=503, content={"detail": str(refused)})

    return app


app = create_app()
