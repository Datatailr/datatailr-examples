"""ORE Desk Pricing API: the price and the Greeks of one trade ticket, from ORE.

Other Datatailr jobs reach this service at http://ore-desk-pricing-api.
The service holds no state. Every request prices against the sample market
with the bumps that the request carries.
"""

import os
from typing import Annotated

from fastapi import FastAPI
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from ore_desk.common import greeks, market
from ore_desk.common.constants import COMMODITIES, LABEL, LOT_SIZE, MARKET_DATE, UNIT
from ore_desk.common.engine import OreError
from ore_desk.common.market import Bump
from ore_desk.common.tickets import Ticket
from ore_desk.common.trade_xml import to_trade_xml
from ore_desk.services import mcp_tools

DEFAULT_SHIFTS = list(range(-30, 31, 5))
Shift = Annotated[float, Field(gt=-90, le=500)]

app = FastAPI(
    title="ORE Desk Pricing API",
    description="Prices commodity options, swaps and swaptions with the Open Source Risk Engine. "
    "Market date 2025-02-10, ORE sample data.",
)


class PriceRequest(BaseModel):
    ticket: Ticket
    bumps: list[Bump] = []


class LadderRequest(PriceRequest):
    shifts_pct: list[Shift] = Field(default=DEFAULT_SHIFTS, max_length=41)


class PriceResponse(greeks.Greeks):
    trade_xml: str


class Curve(BaseModel):
    name: str
    label: str
    unit: str
    lot_size: int
    forwards: list[tuple[str, float]]  # futures expiry date, price in USD
    atm_vols: list[tuple[str, float]]  # contract number, lognormal volatility


class MarketResponse(BaseModel):
    market_date: str
    commodities: list[Curve]


class BucketsResponse(BaseModel):
    unit: str
    buckets: list[tuple[str, float]]  # futures expiry date, delta in units


class LadderResponse(BaseModel):
    points: list[tuple[float, float]]  # forward shift in percent, price in USD


@app.exception_handler(OreError)
def ore_failed(request, error: OreError):
    """ORE could not price the trade. The caller gets the ORE message, never a price."""
    return JSONResponse(status_code=502, content={"detail": str(error)})


@app.exception_handler(ValueError)
def bad_market(request, error: ValueError):
    """A bump made a price or a volatility zero or negative."""
    return JSONResponse(status_code=422, content={"detail": str(error)})


@app.get("/health", response_class=PlainTextResponse, summary="Check that the service runs")
def health() -> str:
    return "OK"


@app.get("/market", response_model=MarketResponse, summary="The sample market curves")
def get_market():
    lines = market.default_lines()
    return MarketResponse(
        market_date=MARKET_DATE.isoformat(),
        commodities=[
            Curve(
                name=name,
                label=LABEL[name],
                unit=UNIT[name],
                lot_size=LOT_SIZE[name],
                forwards=[(expiry.isoformat(), value) for expiry, value in market.forward_curve(lines, name)],
                atm_vols=market.atm_vol_curve(lines, name),
            )
            for name in COMMODITIES
        ],
    )


@app.post("/price", response_model=PriceResponse, summary="Price and Greeks of one ticket")
def post_price(request: PriceRequest):
    result = greeks.greeks(request.ticket, request.bumps)
    return PriceResponse(**result.model_dump(), trade_xml=to_trade_xml(request.ticket, "TICKET"))


@app.post("/price/delta-by-month", response_model=BucketsResponse, summary="Delta against each futures expiry")
def post_delta_by_month(request: PriceRequest):
    buckets = greeks.delta_by_expiry([request.ticket], request.ticket.commodity, request.bumps)
    return BucketsResponse(
        unit=UNIT[request.ticket.commodity],
        buckets=[(expiry.isoformat(), delta) for expiry, delta in buckets],
    )


@app.post("/price/ladder", response_model=LadderResponse, summary="Price for a list of forward shifts")
def post_ladder(request: LadderRequest):
    return LadderResponse(points=greeks.ladder(request.ticket, request.shifts_pct, request.bumps))


mcp_tools.attach(app)  # the same four functions as MCP tools, at /mcp


def root_path() -> str:
    """The URL prefix of the service on Datatailr: /job/<environment>/<name>. On a laptop it is empty.

    The platform proxy removes the prefix from each request. The Swagger page needs it,
    because the browser loads the OpenAPI document and sends the examples under the prefix.
    """
    name = os.environ.get("DATATAILR_JOB_NAME")
    return f"/job/{os.environ.get('DATATAILR_JOB_ENVIRONMENT', 'dev')}/{name}" if name else ""


def main(port):
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(port), root_path=root_path())
