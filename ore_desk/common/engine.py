"""Run ORE on a list of trades and a market, and read the results back.

ORE (Open Source Risk Engine) reads its inputs from files. Each run gets a
new temporary folder with the trades, the market quotes and a run
configuration. The static configuration files come from `ore_input`.
"""

import contextlib
import json
import multiprocessing
import os
import re
import shutil
import sys
import tempfile
import threading
import types
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

from ore_desk.common.constants import MARKET_DATE

INPUT_DIR = Path(__file__).parent / "ore_input"

STATIC_FILES = ("conventions.xml", "curveconfig.xml", "pricingengine.xml", "todaysmarket.xml", "fixings.txt")

ORE_XML = """<?xml version="1.0"?>
<ORE>
  <Setup>
    <Parameter name="asofDate">{asof}</Parameter>
    <Parameter name="inputPath">{input_path}</Parameter>
    <Parameter name="outputPath">{output_path}</Parameter>
    <Parameter name="logFile">log.txt</Parameter>
    <Parameter name="logMask">3</Parameter>
    <Parameter name="marketDataFile">marketdata.txt</Parameter>
    <Parameter name="fixingDataFile">fixings.txt</Parameter>
    <Parameter name="implyTodaysFixings">N</Parameter>
    <Parameter name="curveConfigFile">curveconfig.xml</Parameter>
    <Parameter name="conventionsFile">conventions.xml</Parameter>
    <Parameter name="marketConfigFile">todaysmarket.xml</Parameter>
    <Parameter name="pricingEnginesFile">pricingengine.xml</Parameter>
    <Parameter name="portfolioFile">portfolio.xml</Parameter>
    <Parameter name="observationModel">None</Parameter>
    <Parameter name="continueOnError">false</Parameter>
  </Setup>
  <Markets>
    <Parameter name="pricing">default</Parameter>
  </Markets>
  <Analytics>
    <Analytic type="npv">
      <Parameter name="active">Y</Parameter>
      <Parameter name="baseCurrency">USD</Parameter>
      <Parameter name="outputFileName">npv.csv</Parameter>
      <Parameter name="additionalResults">Y</Parameter>
    </Analytic>
  </Analytics>
</ORE>
"""

# ORE keeps global state (the valuation date, the index fixings), so one
# process runs one ORE job at a time. Parallel work uses processes.
_LOCK = threading.Lock()
_MAIN_LOCK = threading.Lock()
_POOL = None
_POOL_WORKERS = 0


MAX_WORKERS = 4  # one ORE worker process uses about 350 MB
_TRADE_ID = re.compile(r'<Trade id="([^"]*)"')


def worker_count() -> int:
    """How many ORE processes run side by side. The variable ORE_DESK_WORKERS sets it.

    `os.cpu_count()` is the CPU count of the node, not of the job, so the default has a cap.
    """
    wanted = os.environ.get("ORE_DESK_WORKERS")
    if wanted and wanted.isdigit() and int(wanted) > 0:
        return int(wanted)
    return min(os.cpu_count() or 1, MAX_WORKERS)


class OreError(Exception):
    """ORE did not price a trade. The message is the ORE error text."""


@dataclass
class OreResult:
    npv: dict[str, float]
    additional: dict[str, dict[str, str]] = field(default_factory=dict)
    market_used: list[str] = field(default_factory=list)


@lru_cache(maxsize=1)
def _default_market_lines() -> tuple[str, ...]:
    text = (INPUT_DIR / "marketdata.txt").read_text()
    return tuple(line.strip() for line in text.splitlines() if line.strip() and not line.startswith("#"))


def default_market_lines() -> list[str]:
    """The sample market, one `date,key,value` line for each quote."""
    return list(_default_market_lines())


def report_rows(report) -> list[dict]:
    """Turn an ORE in-memory report into a list of rows."""
    getters = {0: report.dataAsSize, 1: report.dataAsReal, 2: report.dataAsString, 3: report.dataAsDate, 4: report.dataAsPeriod}
    headers = [report.header(i) for i in range(report.columns())]
    columns = [list(getters[report.columnType(i)](i)) for i in range(report.columns())]
    return [dict(zip(headers, row)) for row in zip(*columns)]


def _error_messages(app) -> list[str]:
    messages = []
    for raw in app.getErrors():
        try:
            item = json.loads(raw)
        except ValueError:
            messages.append(str(raw))
            continue
        if item.get("category") != "Error":
            continue
        details = ", ".join(f"{f.get('name')}={f.get('value')}" for f in item.get("sub_fields", []))
        text = f"{item.get('message', '')} ({details})" if details else item.get("message", "")
        if text not in messages:
            messages.append(text)
    return messages


def _link_or_copy(source: Path, target: Path) -> None:
    try:
        os.symlink(source, target)
    except OSError:
        shutil.copy(source, target)


def run_ore(trades_xml: list[str], market_lines: list[str] | None = None, input_dir: Path = INPUT_DIR) -> OreResult:
    """Price the trades with ORE and return the price of each trade.

    Each item of `trades_xml` is one `<Trade id="...">` element.
    `market_lines` replaces the sample market, for example with bumped quotes.
    A trade that ORE cannot price raises OreError. ORE itself reports such a
    trade with a price of zero, which must never reach a trader as a price.
    """
    import ORE  # imported here, so that this module loads on a machine with no ORE wheel

    input_dir = Path(input_dir)
    with _LOCK, tempfile.TemporaryDirectory(prefix="ore_desk_") as tmp:
        run_dir = Path(tmp)
        out_dir = run_dir / "out"
        out_dir.mkdir()
        for name in STATIC_FILES:
            _link_or_copy(input_dir / name, run_dir / name)
        if market_lines is None:
            _link_or_copy(input_dir / "marketdata.txt", run_dir / "marketdata.txt")
        else:
            (run_dir / "marketdata.txt").write_text("\n".join(market_lines) + "\n")
        (run_dir / "portfolio.xml").write_text("<Portfolio>\n" + "\n".join(trades_xml) + "\n</Portfolio>\n")
        (run_dir / "ore.xml").write_text(
            ORE_XML.format(asof=MARKET_DATE.isoformat(), input_path=run_dir, output_path=out_dir)
        )

        params = ORE.Parameters()
        params.fromFile(str(run_dir / "ore.xml"))
        app = ORE.OREApp(params, False)
        app.run()

        errors = _error_messages(app)
        if errors:
            raise OreError("; ".join(errors))
        try:
            npv_rows = report_rows(app.getReport("npv"))
            extra_rows = report_rows(app.getReport("additional_results"))
            market_rows = report_rows(app.getReport("marketdata"))
        except RuntimeError as error:
            raise OreError(f"ORE gave no result: {error}") from error

    npv = {row["TradeId"]: float(row["NPV"]) for row in npv_rows}
    missing = [trade_id for xml in trades_xml for trade_id in _TRADE_ID.findall(xml) if trade_id not in npv]
    if missing:
        raise OreError(f"ORE gave no price for the trade {', '.join(missing)}")
    additional: dict[str, dict[str, str]] = {}
    for row in extra_rows:
        additional.setdefault(row["TradeId"], {})[row["ResultId"]] = row["ResultValue"]
    return OreResult(npv=npv, additional=additional, market_used=[row["datumId"] for row in market_rows])


def _run_job(job: tuple[list[str], list[str] | None]) -> OreResult:
    trades_xml, market_lines = job
    return run_ore(trades_xml, market_lines)


@contextlib.contextmanager
def _plain_main():
    """Hide the main module while worker processes start.

    A "spawn" worker loads the main module of its parent again. Under a job
    runner, that module can be a script that the worker cannot load, and the
    whole pool then breaks. The workers need only this module, so they get a
    main module with no file.
    """
    with _MAIN_LOCK:
        real = sys.modules["__main__"]
        sys.modules["__main__"] = types.ModuleType("__main__")
        try:
            yield
        finally:
            sys.modules["__main__"] = real


def _pool(workers: int) -> ProcessPoolExecutor:
    global _POOL, _POOL_WORKERS
    if _POOL is None or _POOL_WORKERS != workers:
        _drop_pool()
        _POOL = ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("spawn"))
        _POOL_WORKERS = workers
    return _POOL


def _drop_pool() -> None:
    global _POOL
    if _POOL is not None:
        _POOL.shutdown(wait=False, cancel_futures=True)
        _POOL = None


def run_many(jobs: list[tuple[list[str], list[str] | None]], workers: int | None = None) -> list[OreResult]:
    """Run several ORE jobs in parallel processes. The results keep the order of `jobs`."""
    workers = workers or worker_count()
    if len(jobs) <= 1 or workers <= 1:
        return [_run_job(job) for job in jobs]
    try:
        with _plain_main():  # the pool starts its workers while it takes the jobs
            results = _pool(workers).map(_run_job, jobs)
        return list(results)
    except BrokenProcessPool:
        _drop_pool()  # a worker died: do the jobs in this process, and make a new pool next time
        return [_run_job(job) for job in jobs]
