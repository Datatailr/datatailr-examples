"""The MCP endpoint of the Pricing API: the tools that an AI assistant calls at /mcp."""

import json
import logging
from datetime import date

import pytest
from fastapi.testclient import TestClient

from ore_desk.common.engine import OreError
from ore_desk.common.greeks import Greeks
from ore_desk.services import mcp_tools, pricing_api

HEADERS = {"accept": "application/json, text/event-stream", "content-type": "application/json"}
USER = {"x-datatailr-user": json.dumps({"name": "alice"})}
CALL = dict(product="option", commodity="NYMEX:NG", quantity=500000, option_type="call", position="long", strike=3.5, expiry="2026-04-19")
STUB = Greeks(price=1.0, delta=2.0, gamma=3.0, vega=4.0, delta_lots=0.0002, unit="MMBtu")
INITIALIZE = {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}


@pytest.fixture(scope="module")
def client():
    with TestClient(pricing_api.app) as started:  # runs the lifespan once for the module
        yield started


def rpc(client, method, params=None, path="/mcp", headers=USER):
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}
    return client.post(path, json=body, headers={**HEADERS, **headers}, follow_redirects=False)


def call(client, name, arguments, **kwargs):
    return rpc(client, "tools/call", {"name": name, "arguments": arguments}, **kwargs).json()["result"]


def text(result) -> str:
    return result["content"][0]["text"]


def tools(client) -> dict:
    return {tool["name"]: tool for tool in rpc(client, "tools/list").json()["result"]["tools"]}


def test_the_four_tools_are_listed_as_read_only(client):
    listed = tools(client)
    assert set(listed) == {"get_market", "price_ticket", "delta_by_month", "price_ladder"}
    assert all(tool["annotations"]["readOnlyHint"] is True for tool in listed.values())


def test_the_price_tool_description_names_commodities_units_and_market_date(client):
    description = tools(client)["price_ticket"]["description"]
    for fact in ("NYMEX:NG", "NYMEX:CL", "ICE:B", "MMBtu", "barrels", "2025-02-10"):
        assert fact in description
    for product in ("option", "strip", "apo", "swap", "swaption"):
        assert f'"{product}"' in description


def test_get_market_returns_the_three_curves(client):
    market = call(client, "get_market", {})["structuredContent"]
    assert market["market_date"] == "2025-02-10"
    assert len(market["commodities"]) == 3


def test_price_ticket_returns_the_greeks_without_the_trade_xml(client, monkeypatch):
    monkeypatch.setattr(pricing_api.greeks, "greeks", lambda ticket, bumps: STUB)
    result = call(client, "price_ticket", {"ticket": CALL})
    assert result["structuredContent"] == STUB.model_dump()
    assert "trade_xml" not in text(result)


def test_delta_by_month_returns_unit_and_buckets(client, monkeypatch):
    monkeypatch.setattr(pricing_api.greeks, "delta_by_expiry", lambda tickets, commodity, bumps: [(date(2026, 4, 28), 5.0)])
    result = call(client, "delta_by_month", {"ticket": CALL})
    assert result["structuredContent"] == {"unit": "MMBtu", "buckets": [["2026-04-28", 5.0]]}


def test_price_ladder_uses_the_default_shifts(client, monkeypatch):
    seen = []

    def ladder(ticket, shifts, bumps):
        seen.append(shifts)
        return [(0.0, 1.0)]

    monkeypatch.setattr(pricing_api.greeks, "ladder", ladder)
    result = call(client, "price_ladder", {"ticket": CALL})
    assert seen == [list(range(-30, 31, 5))]
    assert result["structuredContent"] == {"points": [[0.0, 1.0]]}


def test_a_wrong_ticket_returns_the_reason(client):
    result = call(client, "price_ticket", {"ticket": {**CALL, "expiry": "2020-01-01"}})
    assert result["isError"] is True
    assert "expiry must be after the market date" in text(result)


def test_an_unknown_ticket_field_is_named_in_the_error(client):
    result = call(client, "price_ticket", {"ticket": {**CALL, "colour": "red"}})
    assert result["isError"] is True
    assert "colour" in text(result)


def test_too_many_shifts_are_refused(client):
    result = call(client, "price_ladder", {"ticket": CALL, "shifts_pct": [float(shift) for shift in range(42)]})
    assert result["isError"] is True
    assert "shifts_pct" in text(result)


def test_an_ore_failure_returns_the_ore_message(client, monkeypatch):
    def fail(ticket, bumps):
        raise OreError("no curve for ICE:B")

    monkeypatch.setattr(pricing_api.greeks, "greeks", fail)
    result = call(client, "price_ticket", {"ticket": CALL})
    assert result["isError"] is True
    assert "no curve for ICE:B" in text(result)


def test_a_bad_bump_returns_the_reason(client, monkeypatch):
    def fail(ticket, bumps):
        raise ValueError("the bumped price is not positive")

    monkeypatch.setattr(pricing_api.greeks, "greeks", fail)
    result = call(client, "price_ticket", {"ticket": CALL})
    assert result["isError"] is True
    assert "the bumped price is not positive" in text(result)


def test_the_endpoint_answers_with_a_token_in_the_query_and_no_redirect(client):
    assert rpc(client, "tools/list", path="/mcp?__datatailr_user_cookie__=abc").status_code == 200


def test_an_unknown_host_header_is_accepted(client):
    headers = {**USER, "host": "ore-desk-pricing-api.dev.example.local"}
    assert rpc(client, "tools/list", headers=headers).status_code == 200


def test_initialize_twice_and_a_call_with_no_initialize_succeed(client):
    assert rpc(client, "initialize", INITIALIZE).status_code == 200
    assert rpc(client, "initialize", INITIALIZE).status_code == 200
    assert call(client, "get_market", {})["isError"] is False


def test_the_rest_routes_still_answer(client):
    assert client.get("/health").text.strip() == "OK"


def test_the_rest_errors_keep_their_json_answers(client):
    # The desk app reads the JSON of an error. An answer in plain text looks like a service that is down.
    unknown = client.get("/nope")
    assert unknown.status_code == 404 and unknown.json() == {"detail": "Not Found"}
    wrong_method = client.get("/price")
    assert wrong_method.status_code == 405 and wrong_method.json() == {"detail": "Method Not Allowed"}
    assert client.post("/price/", json={}, follow_redirects=False).status_code == 307


def logged(caplog) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.name == "ore_desk.mcp"]


def test_redact_hides_the_token_value():
    assert mcp_tools.redact("/mcp?__datatailr_user_cookie__=abc123&x=1") == "/mcp?__datatailr_user_cookie__=***&x=1"
    assert (
        mcp_tools.redact('"POST /mcp?__datatailr_user_cookie__=a+b/c== HTTP/1.1" 200')
        == '"POST /mcp?__datatailr_user_cookie__=*** HTTP/1.1" 200'
    )
    assert mcp_tools.redact("/price") == "/price"


def test_redact_hides_a_token_under_an_upper_case_name():
    # nginx reads the argument name without case, so this spelling is a valid token also.
    assert mcp_tools.redact("/mcp?__DATATAILR_USER_COOKIE__=abc123") == "/mcp?__DATATAILR_USER_COOKIE__=***"


def test_the_filter_rewrites_an_access_record():
    args = ("1.2.3.4:5", "POST", "/mcp?__datatailr_user_cookie__=abc123", "1.1", 200)
    record = logging.LogRecord("uvicorn.access", logging.INFO, __file__, 1, '%s - "%s %s HTTP/%s" %d', args, None)
    assert mcp_tools.TokenFilter().filter(record) is True
    assert "abc123" not in record.getMessage() and "***" in record.getMessage()
    assert record.args[4] == 200


def test_the_access_logger_has_one_filter_after_startup(client):
    filters = [f for f in logging.getLogger("uvicorn.access").filters if isinstance(f, mcp_tools.TokenFilter)]
    assert len(filters) == 1


def test_a_tool_call_logs_the_tool_and_the_user(client, caplog):
    with caplog.at_level(logging.INFO, logger="ore_desk.mcp"):
        call(client, "get_market", {})
    assert logged(caplog) == ["mcp tool=get_market user=alice"]


def test_a_call_with_no_user_header_logs_local(client, caplog):
    with caplog.at_level(logging.INFO, logger="ore_desk.mcp"):
        result = call(client, "get_market", {}, headers={})
    assert result["isError"] is False
    assert logged(caplog) == ["mcp tool=get_market user=local"]


def test_a_call_with_a_broken_user_header_logs_local(client, caplog):
    with caplog.at_level(logging.INFO, logger="ore_desk.mcp"):
        result = call(client, "get_market", {}, headers={"x-datatailr-user": "not json"})
    assert result["isError"] is False
    assert logged(caplog) == ["mcp tool=get_market user=local"]


def test_the_tool_log_adds_no_second_handler(client):
    # The MCP SDK gives the root logger a handler. A handler here also would print each line twice.
    log = logging.getLogger("ore_desk.mcp")
    assert log.handlers == [] and log.isEnabledFor(logging.INFO)


def mcp_operation(client) -> dict:
    return client.get("/openapi.json").json()["paths"]["/mcp"]["post"]


def test_the_openapi_document_lists_the_mcp_endpoint(client):
    document = client.get("/openapi.json").json()
    operation = document["paths"]["/mcp"]["post"]
    assert operation["tags"] == ["MCP"]
    assert "AI assistant" in operation["summary"]
    assert "MCP" in document["info"]["description"]
    assert {"/health", "/market", "/price", "/price/delta-by-month", "/price/ladder"} <= set(document["paths"])


def test_the_mcp_guide_names_every_tool_and_the_address(client):
    guide = mcp_operation(client)["description"]
    for name in tools(client):
        assert f"`{name}`" in guide
    assert "/job/<environment>/ore-desk-pricing-api/mcp" in guide
    assert "__datatailr_user_cookie__" in guide


def test_each_example_of_the_swagger_page_is_a_valid_call(client, monkeypatch):
    monkeypatch.setattr(pricing_api.greeks, "greeks", lambda ticket, bumps: STUB)
    examples = mcp_operation(client)["requestBody"]["content"]["application/json"]["examples"]
    assert {"tools/list", "tools/call"} <= {example["value"]["method"] for example in examples.values()}
    for example in examples.values():
        # The Swagger page sends only this Accept header.
        answer = client.post("/mcp", json=example["value"], headers={"accept": "application/json"})
        assert answer.status_code == 200
        assert "error" not in answer.json() and answer.json()["result"].get("isError") is not True


PREFIX = "/job/dev/ore-desk-pricing-api"


def test_the_url_prefix_comes_from_the_job_variables(monkeypatch):
    monkeypatch.delenv("DATATAILR_JOB_NAME", raising=False)
    assert pricing_api.root_path() == ""  # a laptop
    monkeypatch.setenv("DATATAILR_JOB_NAME", "ore-desk-pricing-api")
    monkeypatch.setenv("DATATAILR_JOB_ENVIRONMENT", "dev")
    assert pricing_api.root_path() == PREFIX


def test_main_gives_the_url_prefix_to_the_server(monkeypatch):
    import uvicorn

    started = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **options: started.update(options))
    monkeypatch.setenv("DATATAILR_JOB_NAME", "ore-desk-pricing-api")
    monkeypatch.setenv("DATATAILR_JOB_ENVIRONMENT", "dev")
    pricing_api.main("8080")
    assert started == {"host": "0.0.0.0", "port": 8080, "root_path": PREFIX}


def test_the_swagger_page_works_under_the_url_prefix():
    # On Datatailr the browser sees the service under /job/<environment>/<name>. The proxy removes the prefix.
    behind_proxy = TestClient(pricing_api.app, root_path=PREFIX)
    assert f"url: '{PREFIX}/openapi.json'" in behind_proxy.get("/docs").text
    assert behind_proxy.get("/openapi.json").json()["servers"] == [{"url": PREFIX}]
    assert behind_proxy.get("/health").text.strip() == "OK"


def test_a_get_or_a_delete_on_the_endpoint_is_refused_at_once(client):
    # The service sends no messages of its own, so it offers no event stream. The MCP rule for that is 405.
    # An open stream with no data gave no answer at all through the Datatailr proxies.
    for method in ("GET", "DELETE"):
        answer = client.request(method, "/mcp", headers={"accept": "text/event-stream"})
        assert answer.status_code == 405
        assert answer.headers["allow"] == "POST"
