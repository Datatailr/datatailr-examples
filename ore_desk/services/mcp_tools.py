"""The Pricing API as MCP tools: an AI assistant prices a trade ticket at /mcp.

MCP (Model Context Protocol) is the protocol that an assistant such as Claude or
Copilot uses to call tools. Each tool here calls the function behind one REST
route of pricing_api, so the two paths give the same numbers.

The endpoint holds no session. Each request is one POST with a JSON answer, so it
passes the Datatailr proxies like every other request to the service.

On a cluster the caller sends a Datatailr API token in the query argument
__datatailr_user_cookie__. The platform checks it and gives the service the user in
the x-datatailr-user header. This module writes the user of each tool call to the
log, and it keeps the token out of the access log.
"""

import contextlib
import json
import logging
import re
import sys
from typing import Annotated

from fastapi import FastAPI
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from pydantic import Field
from starlette.routing import Route

from ore_desk.common.constants import BANNER
from ore_desk.common.engine import OreError
from ore_desk.common.greeks import Greeks
from ore_desk.common.market import Bump
from ore_desk.common.tickets import Ticket

PATH = "/mcp"
TOKEN_ARGUMENT = "__datatailr_user_cookie__"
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

TAG = "MCP"
SUMMARY = "The pricer as tools for an AI assistant (MCP)"
GUIDE = f"""MCP (Model Context Protocol) is the protocol that an AI assistant, such as Claude or Copilot, uses to call tools.
This endpoint offers the pricer as four read-only tools. Each tool calls the same function as one REST route of this page.

### The tools

| Tool | What it returns |
| --- | --- |
| `get_market` | The forward curve and the at-the-money volatilities of each commodity. |
| `price_ticket` | The price and the Greeks of one trade ticket. |
| `delta_by_month` | The delta of one trade ticket against each futures expiry. |
| `price_ladder` | The price of one trade ticket for a list of forward shifts. |

The assistant reads the ticket fields from the tool descriptions. The method `tools/list` returns them.

### The address

On a laptop the address is `http://127.0.0.1:8811/mcp`. It needs no token.

On Datatailr the address has this form:

`https://<your Datatailr host>/job/<environment>/ore-desk-pricing-api/mcp?{TOKEN_ARGUMENT}=<API token>`

The token belongs to one Datatailr user. Datatailr checks the token and the access of that user to this service.
The service writes the user name of each tool call to its log. Do not share the address, because it holds the token.

### Connect an assistant

These steps follow the documentation of each vendor.

1. Claude: open the Connectors directory, select "Add", then "Add custom connector". Paste the full address and choose "No sign-in".
   The connector is then available in the Claude add-in for Excel, under the "+" button of the chat.
2. Copilot Studio: open the Tools page of an agent, select "Add a tool", "New tool", then "Model Context Protocol".
   Give the address with no query. Choose the authentication "API key", the type "Query" and the parameter name `{TOKEN_ARGUMENT}`.
   Paste the token as the key of the connection.
3. Claude Code: run `claude mcp add --transport http ore-desk "<the full address>"`.

Then ask in plain words, for example: "Price a long call on 500,000 MMBtu of Henry Hub gas, strike 3.50, expiry 19 April 2026."

### Try it on this page

The request is one JSON-RPC message. Choose an example and select "Execute".
A real client sends `initialize` first. This service keeps no session, so each message also works alone."""

EXAMPLES = {
    "list": {
        "summary": "List the tools and their descriptions",
        "value": {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
    },
    "market": {
        "summary": "Call get_market",
        "value": {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "get_market", "arguments": {}}},
    },
    "price": {
        "summary": "Call price_ticket for a gas call option",
        "value": {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "price_ticket",
                "arguments": {
                    "ticket": {
                        "product": "option",
                        "commodity": "NYMEX:NG",
                        "quantity": 500000,
                        "option_type": "call",
                        "position": "long",
                        "strike": 3.5,
                        "expiry": "2026-04-19",
                    }
                },
            },
        },
    },
}

TicketArgument = Annotated[Ticket, Field(description="The trade to price. The tool description lists the fields.")]
BumpsArgument = Annotated[list[Bump], Field(description="Optional shifts of the market before the pricing.")]


log = logging.getLogger("ore_desk.mcp")
_TOKEN = re.compile(rf"({TOKEN_ARGUMENT}=)[^&\s\"]+", re.IGNORECASE)  # nginx reads the name without case
_UNSAFE = re.compile(r"[^\w.@-]")  # a name from a request must not start a new log line


def redact(text: str) -> str:
    """The text with the value of every API token replaced by ***."""
    return _TOKEN.sub(r"\1***", text)


class TokenFilter(logging.Filter):
    """Keeps the API token out of the access log. uvicorn prints the query string of each request."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = redact(record.msg)
        if isinstance(record.args, tuple):
            record.args = tuple(redact(arg) if isinstance(arg, str) else arg for arg in record.args)
        return True


def caller(headers) -> str:
    """The name in the x-datatailr-user header. The platform puts it there. On a laptop it is 'local'."""
    try:
        name = json.loads((headers or {}).get("x-datatailr-user", "null")).get("name")
    except (AttributeError, ValueError):
        name = None
    return _UNSAFE.sub("?", str(name)) if name else "local"


async def log_tool_calls(ctx, call_next):
    """One log line for each tool call, also for a call that the argument check refuses."""
    if ctx.method == "tools/call":
        tool = _UNSAFE.sub("?", str((ctx.params or {}).get("name")))
        log.info("mcp tool=%s user=%s", tool, caller(getattr(ctx.request, "headers", None)))
    return await call_next(ctx)


def _start_logging() -> None:
    access = logging.getLogger("uvicorn.access")
    if not any(isinstance(item, TokenFilter) for item in access.filters):
        access.addFilter(TokenFilter())
    log.setLevel(logging.INFO)
    if not log.hasHandlers():  # the MCP SDK gives the root logger a handler. Without one, INFO records need one here
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter("%(levelname)s:     %(message)s"))
        log.addHandler(handler)


@contextlib.contextmanager
def _reason():
    """The assistant gets the reason of a pricing failure. Without this it gets only 'Error executing tool'."""
    try:
        yield
    except (OreError, ValueError) as error:
        raise ToolError(str(error)) from error


def create_server() -> MCPServer:
    from ore_desk.services import pricing_api as api  # pricing_api imports this module

    server = MCPServer("ORE Desk Pricing API", instructions=INSTRUCTIONS, middleware=[log_tool_calls])

    @server.tool(annotations=READ_ONLY)
    def get_market() -> api.MarketResponse:
        """The sample market: for each commodity the unit, the futures lot size, the forward curve
        (futures expiry date and price in USD) and the at-the-money volatilities."""
        return api.get_market()

    @server.tool(annotations=READ_ONLY, description=PRICE_TICKET)
    def price_ticket(ticket: TicketArgument, bumps: BumpsArgument = []) -> Greeks:
        with _reason():
            priced = api.post_price(api.PriceRequest(ticket=ticket, bumps=bumps))
        return Greeks(**priced.model_dump(exclude={"trade_xml"}))

    @server.tool(annotations=READ_ONLY, description=DELTA_BY_MONTH)
    def delta_by_month(ticket: TicketArgument, bumps: BumpsArgument = []) -> api.BucketsResponse:
        with _reason():
            return api.post_delta_by_month(api.PriceRequest(ticket=ticket, bumps=bumps))

    @server.tool(annotations=READ_ONLY, description=PRICE_LADDER)
    def price_ladder(
        ticket: TicketArgument,
        shifts_pct: Annotated[
            list[api.Shift],
            Field(max_length=41, description="Forward shifts in percent, 41 at most. The default is -30 to 30 in steps of 5."),
        ] = api.DEFAULT_SHIFTS,
        bumps: BumpsArgument = [],
    ) -> api.LadderResponse:
        with _reason():
            return api.post_ladder(api.LadderRequest(ticket=ticket, shifts_pct=shifts_pct, bumps=bumps))

    return server


def _document(app: FastAPI) -> None:
    """Show the endpoint on the Swagger page. FastAPI lists only its own routes, and /mcp is not one of them."""
    build = app.openapi
    app.description += "\n\nAn AI assistant can use the pricer through MCP. The section MCP of this page says how."

    def openapi() -> dict:
        if app.openapi_schema is None:
            schema = build()
            schema.setdefault("tags", []).append({"name": TAG, "description": "The pricer as tools for an AI assistant."})
            schema["paths"][PATH] = {
                "post": {
                    "tags": [TAG],
                    "summary": SUMMARY,
                    "description": GUIDE,
                    "operationId": "mcp",
                    "requestBody": {
                        "required": True,
                        "content": {"application/json": {"schema": {"type": "object"}, "examples": EXAMPLES}},
                    },
                    "responses": {
                        "200": {
                            "description": "One JSON-RPC answer. A tool failure has `isError: true` and the reason in its text.",
                            "content": {"application/json": {"schema": {"type": "object"}}},
                        }
                    },
                }
            }
        return app.openapi_schema

    app.openapi = openapi


def attach(app: FastAPI) -> MCPServer:
    """Serve the tools at /mcp of the app. The REST routes keep every other path."""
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
        _start_logging()
        async with server.session_manager.run():
            yield

    app.router.lifespan_context = lifespan
    # One route for the exact path. A mount at "/mcp" answers POST /mcp with a redirect, and a redirect loses
    # the /job/<env>/<name> prefix. A mount at "/" takes the 404 and 405 answers of the REST routes.
    # POST only. The service sends no messages of its own, so it offers no event stream on GET, and the MCP rule
    # for that is the answer 405. An open stream with no data gave a client no answer through the Datatailr proxies.
    app.router.routes.append(Route(PATH, endpoint=mcp_app, methods=["POST"]))
    _document(app)
    return server
