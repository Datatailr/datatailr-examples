"""The Pricing API as MCP tools: an AI assistant prices a trade ticket at /mcp.

MCP (Model Context Protocol) is the protocol that an assistant such as Claude or
Copilot uses to call tools. Each tool here calls the function behind one REST
route of pricing_api, so the two paths give the same numbers.

The endpoint holds no session. Each request is one POST with a JSON answer, so it
passes the Datatailr proxies like every other request to the service.
"""

import contextlib
from typing import Annotated

from fastapi import FastAPI
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from pydantic import Field

from ore_desk.common.constants import BANNER
from ore_desk.common.engine import OreError
from ore_desk.common.greeks import Greeks
from ore_desk.common.market import Bump
from ore_desk.common.tickets import Ticket

PATH = "/mcp"
READ_ONLY = ToolAnnotations(readOnlyHint=True)  # no tool changes anything

INSTRUCTIONS = (
    "Prices commodity options, swaps and swaptions on natural gas and crude oil with the "
    f"Open Source Risk Engine (ORE). {BANNER}: the prices are sample data, not live quotes. "
    "Call get_market first to see the forward curves and the volatilities. "
    "All prices are in USD. No tool stores or changes anything."
)

TICKET = """The ticket is one JSON object. Every date must be after the market date 2025-02-10.

Fields of every ticket:
- "commodity": "NYMEX:NG" (Henry Hub natural gas, in MMBtu), "NYMEX:CL" (WTI crude oil, in barrels, bbl)
  or "ICE:B" (Brent crude oil, in barrels, bbl).
- "quantity": a positive number of MMBtu or barrels.
- "product": one of the five products below. It decides the other fields.

Products:
- "option": a European option on the forward price at expiry. Fields: "option_type" ("call" or "put"),
  "position" ("long" or "short"), "strike", "expiry" (YYYY-MM-DD). The quantity is the total volume.
- "strip": one option for each delivery month. Fields: "option_type", "position", "strike",
  "first_month" and "last_month" (YYYY-MM). The quantity is the volume of each month.
- "apo": an option on the average price over a period. Fields: "option_type", "position", "strike",
  "start" and "end" (YYYY-MM-DD). The quantity is the total volume.
- "swap": a fixed-for-floating swap with monthly periods. Fields: "pay_fixed" (true or false),
  "fixed_price", "first_month" and "last_month" (YYYY-MM). The quantity is the volume of each month.
- "swaption": an option to enter such a swap. Fields: "position", "pay_fixed", "exercise" (YYYY-MM-DD,
  before the first day of first_month), "fixed_price", "first_month" and "last_month" (YYYY-MM).
  The quantity is the volume of each month.

A delivery period has 36 months at most. Send no other fields: an unknown field is an error.

"bumps" is optional. It is a list of market shifts, one for each commodity: "commodity", "forward_pct"
(relative shift of every forward, in percent), "forward_abs" (absolute shift of every forward, in USD)
and "vol_points" (absolute shift of every volatility, in points)."""

PRICE_TICKET = (
    "The price and the Greeks of one trade ticket. Returns the price in USD, the delta in MMBtu or barrels, "
    "the gamma in units for each USD, the vega in USD for each volatility point, and the delta in futures "
    "contracts.\n\n" + TICKET
)
DELTA_BY_MONTH = (
    "The delta of one trade ticket against each futures expiry: which contracts hedge the trade. "
    "Returns the unit and a list of futures expiry date and delta.\n\n" + TICKET
)
PRICE_LADDER = (
    "The price of one trade ticket for a list of shifts of the forward curve, in percent. "
    "Use it to show how the price moves with the market. Returns a list of shift and price in USD.\n\n" + TICKET
)

TicketArgument = Annotated[Ticket, Field(description="The trade to price. The tool description lists the fields.")]
BumpsArgument = Annotated[list[Bump], Field(description="Optional shifts of the market before the pricing.")]


@contextlib.contextmanager
def _reason():
    """The assistant gets the reason of a pricing failure. Without this it gets only 'Error executing tool'."""
    try:
        yield
    except (OreError, ValueError) as error:
        raise ToolError(str(error)) from error


def create_server() -> MCPServer:
    from ore_desk.services import pricing_api as api  # pricing_api imports this module

    server = MCPServer("ORE Desk Pricing API", instructions=INSTRUCTIONS)

    @server.tool(annotations=READ_ONLY)
    def get_market(ctx: Context) -> api.MarketResponse:
        """The sample market: for each commodity the unit, the futures lot size, the forward curve
        (futures expiry date and price in USD) and the at-the-money volatilities."""
        return api.get_market()

    @server.tool(annotations=READ_ONLY, description=PRICE_TICKET)
    def price_ticket(ticket: TicketArgument, ctx: Context, bumps: BumpsArgument = []) -> Greeks:
        with _reason():
            priced = api.post_price(api.PriceRequest(ticket=ticket, bumps=bumps))
        return Greeks(**priced.model_dump(exclude={"trade_xml"}))

    @server.tool(annotations=READ_ONLY, description=DELTA_BY_MONTH)
    def delta_by_month(ticket: TicketArgument, ctx: Context, bumps: BumpsArgument = []) -> api.BucketsResponse:
        with _reason():
            return api.post_delta_by_month(api.PriceRequest(ticket=ticket, bumps=bumps))

    @server.tool(annotations=READ_ONLY, description=PRICE_LADDER)
    def price_ladder(
        ticket: TicketArgument,
        ctx: Context,
        shifts_pct: Annotated[
            list[api.Shift],
            Field(max_length=41, description="Forward shifts in percent, 41 at most. The default is -30 to 30 in steps of 5."),
        ] = api.DEFAULT_SHIFTS,
        bumps: BumpsArgument = [],
    ) -> api.LadderResponse:
        with _reason():
            return api.post_ladder(api.LadderRequest(ticket=ticket, shifts_pct=shifts_pct, bumps=bumps))

    return server


def attach(app: FastAPI) -> MCPServer:
    """Serve the tools at /mcp of the app. Call it after the last REST route: the MCP app takes every other path."""
    server = create_server()
    mcp_app = server.streamable_http_app(
        streamable_http_path=PATH,
        json_response=True,
        stateless_http=True,
        # The Datatailr proxy sets the Host header and authenticates the caller, so the check of the SDK does not apply.
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI):
        async with server.session_manager.run():
            yield

    app.router.lifespan_context = lifespan
    # A mount at "/mcp" answers POST /mcp with a redirect, and a redirect loses the /job/<env>/<name> prefix.
    app.mount("/", mcp_app)
    return server
