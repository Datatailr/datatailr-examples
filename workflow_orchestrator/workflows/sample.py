"""Five small workflows that depend on each other through messages only.

    sample_load_prices-daily
        ├──> sample_build_features-daily ─────┐
        └──> sample_compute_volatility-daily ─┴──> sample_predict-daily ──> sample_report-daily

``sample_load_prices-daily`` handles all products and sends one message for each. The
next three run once for each product and date. The report runs once for each date,
after the predictions of all products. No workflow names the next one: that is in
the trigger files. Replace the calculations with your own.
"""

from __future__ import annotations

import json
import random
import statistics
from pathlib import Path

from datatailr import Blob, Resources, task, workflow

from workflow_orchestrator.orchestrator import current_request, publish
from workflow_orchestrator.orchestrator.store import current_environment

PRODUCTS = ["gas", "oil"]
REQUIREMENTS = str(Path(__file__).resolve().parent.parent / "requirements.txt")
RESOURCES = Resources(memory="256m", cpu=0.25)


def _path(dataset: str, key: dict) -> str:
    return f"workflow_orchestrator_sample/{current_environment()}/{dataset}/{key['date']}_{key['product']}.json"


def _save(dataset: str, key: dict, value) -> None:
    Blob().put(_path(dataset, key), json.dumps(value))


def _load(dataset: str, key: dict):
    return json.loads(Blob().get(_path(dataset, key)))


@task()
def load_prices(product: str, rundate: str) -> dict:
    """Stands in for a data vendor. ``rundate`` comes from Datatailr."""
    key = {"date": str(rundate), "product": product}
    noise = random.Random(f"{rundate} {product}")
    _save("prices", key, [round(70 + noise.gauss(0, 1), 2) for _ in range(30)])
    return key


@task()
def build_features() -> dict:
    key = current_request("sample_build_features-daily")["key"]
    prices = _load("prices", key)
    _save("features", key, {"momentum": prices[-1] - statistics.fmean(prices)})
    return key


@task()
def compute_volatility() -> dict:
    key = current_request("sample_compute_volatility-daily")["key"]
    prices = _load("prices", key)
    _save("volatility", key, statistics.stdev(b - a for a, b in zip(prices, prices[1:])))
    return key


@task()
def predict() -> dict:
    key = current_request("sample_predict-daily")["key"]
    _save("predictions", key, _load("features", key)["momentum"] / _load("volatility", key))
    return key


@task()
def report() -> dict:
    """Runs once for each date, so its request holds one message for each product."""
    request = current_request("sample_report-daily")
    products = sorted(message["product"] for message in request["messages"])
    predictions = {p: _load("predictions", {**request["key"], "product": p}) for p in products}
    Blob().put(
        f"workflow_orchestrator_sample/{current_environment()}/reports/{request['key']['date']}.json",
        json.dumps(predictions),
    )
    return request["key"]


@task()
def announce(job: str, *keys: dict) -> None:
    """The last task of each workflow: the results are saved, so tell the orchestrator."""
    for key in keys:
        publish(job, **key)


@workflow(name="sample_load_prices-daily", python_requirements=REQUIREMENTS, resources=RESOURCES)
def load_prices_daily():
    announce("sample_load_prices-daily", *[load_prices(product).alias(f"load_{product}") for product in PRODUCTS])


@workflow(name="sample_build_features-daily", python_requirements=REQUIREMENTS, resources=RESOURCES)
def build_features_daily():
    announce("sample_build_features-daily", build_features())


@workflow(name="sample_compute_volatility-daily", python_requirements=REQUIREMENTS, resources=RESOURCES)
def compute_volatility_daily():
    announce("sample_compute_volatility-daily", compute_volatility())


@workflow(name="sample_predict-daily", python_requirements=REQUIREMENTS, resources=RESOURCES)
def predict_daily():
    announce("sample_predict-daily", predict())


@workflow(name="sample_report-daily", python_requirements=REQUIREMENTS, resources=RESOURCES)
def report_daily():
    announce("sample_report-daily", report())


WORKFLOWS = [load_prices_daily, build_features_daily, compute_volatility_daily, predict_daily, report_daily]
