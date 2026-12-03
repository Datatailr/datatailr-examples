"""The desk app's calls to the ORE Desk Pricing API."""

import os

import requests

DEFAULT_URL = "http://ore-desk-pricing-api"  # the host name comes from the service name
TIMEOUT = 30  # seconds


class PricingUnavailable(Exception):
    """The Pricing API did not answer."""


def pricing_url() -> str:
    return os.environ.get("ORE_DESK_PRICING_URL", DEFAULT_URL).rstrip("/")


def _answer(response) -> tuple[int, object]:
    try:
        return response.status_code, response.json()
    except ValueError as error:  # a proxy error page, not the service
        raise PricingUnavailable() from error


def get_market() -> tuple[int, object]:
    """The status code and the JSON body of GET /market."""
    try:
        return _answer(requests.get(f"{pricing_url()}/market", timeout=TIMEOUT))
    except requests.RequestException as error:
        raise PricingUnavailable() from error


def post(path: str, body: object) -> tuple[int, object]:
    """The status code and the JSON body of a POST to the Pricing API."""
    try:
        return _answer(requests.post(f"{pricing_url()}{path}", json=body, timeout=TIMEOUT))
    except requests.RequestException as error:
        raise PricingUnavailable() from error
