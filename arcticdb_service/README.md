# ArcticDB on Datatailr

Store pandas time series in Datatailr Blob and retrieve a previous version by number. A private service runs ArcticDB and a local S3 gateway. A read-only Explorer app, a Python client and a verification workflow use the same service.

![ArcticDB Explorer showing 90 synthetic trading days and a table of daily prices](screenshot.png)

## Deploy in DEV

Use Python 3.12 on a Datatailr workstation or a laptop with the Datatailr CLI configured for your installation. From the directory containing this README, run the following commands.

```bash
python -m pip install -r requirements.txt
python deploy.py
```

On a laptop, complete `datatailr setup-cli` first if you have not configured the CLI yet. Check the signed-in user and target installation before deploying.

The script deploys two jobs in DEV. The deployment gives access to the deploying user by default. The numeric user ID in the names lets several users try the template on the same installation.

| Job | Function |
| --- | --- |
| `arcticdb-<user-id>` | Serves reads and writes with 0.5 CPU and 2 GiB of memory |
| `ArcticDB Explorer <user-id>` | Browses data with 0.25 CPU and 768 MiB of memory |

The script prints the DEV job names and storage prefix. Wait for both jobs to start, then open **ArcticDB Explorer** under **ArcticDB** in the app launcher. On the first start with an empty store the service writes 60 synthetic daily prices to `market_demo/NORTH` and appends 30 more. Choose **v0** to see the original series and **v1** to see all 90 rows. The chart displays the selected numeric column in observation order. The table shows the newest rows first. For series longer than 1,000 rows, use **Older** and **Newer** to move between pages. The chart and range selector apply to the current page. Browsing keeps the selected version fixed. Choose **Refresh** to load the latest version.

Run `python deploy.py verify` for an independent workflow that checks both versions against the synthetic data. Input files and cloud credentials are unnecessary. To update just one component, use `python deploy.py service` or `python deploy.py explorer`. Reusing the same owner reuses the jobs and storage prefix.

## Work with pandas

Open [ArcticDB.ipynb](ArcticDB.ipynb) from this directory in Jupyter. Run it as the same user in DEV or use your existing HTTPS CLI session on a laptop. The notebook reads by default. Its optional write test creates a separate scratch symbol.

```python
from arctic_demo.client import ArcticClient

db = ArcticClient()
print(db.libraries())
print(db.symbols("market_demo"))
prices = db.read("market_demo", "NORTH", version=1, start="2025-02-01", end="2025-03-01")
print(prices.attrs)
print(prices.tail())
```

For your own data, use a timezone-aware DatetimeIndex in ascending order. The client converts it to UTC. Both range bounds are inclusive. Repeated timestamps within one batch are allowed. The first timestamp of an append must be later than the last stored timestamp.

```python
first = db.write("research", "example", prices.iloc[:5])
second = db.write("research", "example", prices.iloc[5:], mode="append")
original = db.read("research", "example", version=first["version"])
```

The default mode rejects existing symbols. Use `mode="replace"` only when you intend to write a new complete version. Keep the sample symbol unchanged for the verification workflow. Use letters, digits, underscores and hyphens in library and symbol names, starting with a letter or digit.

## Share a service and promote it

The default is owner-only. For team access, select existing platform groups before deploying both jobs. Leave either variable unset to omit that role. Keep these settings consistent across redeployments.

```bash
export ARCTIC_READ_GROUP=research
export ARCTIC_WRITE_GROUP=feeds
export ARCTIC_PREFIX=market-research
python deploy.py
```

- Readers can use the Explorer and read every library through the service. Writers can also create and append data and replace symbols outside managed live feeds. Only the owner can deploy, operate or promote the jobs and run retention. Workflow access follows the identity that runs the job.
- A teammate selects the owner's service explicitly, for example `ArcticClient(service="arcticdb-42")`. Jobs can also set `ARCTIC_SERVICE`. The Explorer reads as its owner, so keep its access list aligned with the service.
- The default prefix is the service name. A custom prefix must be 3–57 lowercase letters, digits or hyphens with alphanumeric ends. Changing it selects a different store. Reserve one unique prefix per deployment.
- Datatailr builds in DEV. Promote the service and Explorer together from DEV to PRE and then PROD using the platform, and start each promoted job. At runtime the service appends `-dev`, `-pre` or `-prod` to its prefix. Each store starts independently. Promotions do not copy data. Check memberships and Blob permissions in each environment before granting access.
- Set `ARCTIC_SEED=0` to start an empty DEV store. Only DEV seeds data. The verification workflow and the notebook's initial comparison require the sample.

### Read production from a workstation

Same-environment jobs use internal service DNS. From a DEV workstation, an explicit different environment uses a separately authenticated HTTPS CLI session on the target installation. The client blocks cross-environment writes, including from a laptop targeting PROD. This needs network access and a CLI login available on the workstation. It never falls back to the local DEV service. Use a reader identity on the target service to enforce permissions independently of the client.

```python
prod = ArcticClient(service="arcticdb-42", environment="prod")
print(prod.libraries())
```

Before using production data, test the connection with a reader account and check that the target service denies writes. If the workstation cannot reach the approved HTTPS endpoint, use a laptop with the CLI configured for the installation. Do not mount production storage into a DEV writer.

## Parallel option calculations

Run strike calculations independently, then pass the resulting DataFrames for one contract to one writer. The helper sorts by UTC timestamp, checks for conflicting keys and writes one version. Include any other columns needed to identify a quote, such as price type. Keep each commit within 50,000 rows. Split larger histories into disjoint time windows and keep all strikes for a timestamp together.

```python
saved = db.write_partitions("options", "JAN", [low_strikes, high_strikes], keys=["strike", "cp"])
snapshot = db.read("options", "JAN", version=saved["version"])
```

The returned library, symbol and version identify the input for a downstream workflow. An append must start strictly after the last stored timestamp. Separate writers cannot independently append the same timestamp to one symbol.

## Two-pass backtests

The [notebook](ArcticDB.ipynb) includes a runnable example. Give each strategy run its own symbol. Use a DataFrame with one timestamp per day and three list-of-dictionary columns named `starting_position`, `eod_orders` and `final_position`. Each leg needs `contract` and numeric `size`. Options add `strike` and `cp` (C or P). A leg can also carry `price`.

```python
from arctic_demo.backtest import flatten_positions, restore_positions

saved = db.write("positions", "run1", flatten_positions(days))
replay = restore_positions(db.read("positions", "run1", version=saved["version"]))
db.write("pnl", "run1", daily_pnl.assign(positions_version=saved["version"]))
```

The first pass writes ordered scalar rows, including a marker for empty days. The second pass can calculate P&L independently per day and record the version it used. The writes are independent. Read complete days by date range for reconstruction. A preview page may split a day. Numeric leg fields use float64.

## Seven-day retention for live feeds

Retention is off by default. Only explicitly listed libraries ending in `_live` qualify. First configure the service, then preview as its owner in Python.

```bash
export ARCTIC_LIVE_LIBRARIES=quotes_live,trades_live
python deploy.py service
```

```python
print(db.retain_live())
```

**Applying retention deletes data.** Each run removes timestamps strictly older than seven days at the time of the run. It deletes completely expired symbols and prunes previous versions when trimming a symbol. Keep long-term history in separate libraries. Use fresh append-only libraries. The service rejects full replacements for configured live feeds. The operation can make incremental progress across symbols. Rerun it after an interruption.

For a one-time cleanup, call `db.retain_live(apply=True, libraries=["quotes_live", "trades_live"])`. To schedule daily cleanup at midnight UTC, run `python deploy.py retention` with the same exported list. The service rejects a mismatched list. Stop the scheduled workflow before changing the policy. Only promote and start the schedule where cleanup is intended.

## Storage and limits

- The service runs a single writer. ArcticDB uses the S3 interface on a loopback socket in the same container. A separate Python process translates requests into Datatailr Blob operations. The gateway adapts the [Neon Postgres example](https://github.com/Datatailr/datatailr-examples/tree/main/neon_postgres/s3_gateway) and is included here so the template works on its own.
- The gateway stores objects under `arcticdb-<user-id>-dev/` in the platform user-data bucket. Redeploying the service leaves the stored data in place. Keep this prefix exclusive to this service. Run only one writer per store.
- Service access and Blob permissions are separate. Check the underlying Blob ACLs before using private data. Keep the unauthenticated S3 gateway on loopback. Only share the app with users who can read all of its data.
- The API accepts up to 50,000 rows per write, subject to ingress limits. It exchanges scalar columns as JSON and reserves `ts` for UTC timestamps. Use the backtest helpers for supported lists of positions. Arbitrary objects and exact pandas dtype preservation are outside the example. The Explorer requests at most 1,000 rows per page using ArcticDB row ranges. From Python, use `db.read_page("market_demo", "NORTH", version=1, page=0)` for the newest page as JSON. For DataFrames, `db.read()` loads the selected interval in memory. Supply date bounds for large series.
- Stop the service and app from the Jobs page when finished. The verification workflow runs once on demand.

## Run locally

Use Python 3.12 on Linux or macOS. The gateway inherits a loopback socket from the service. These local commands use a directory called `.local-store/` and require no platform session.

```bash
python -m pip install -r requirements-dev.txt
python -m arctic_demo.service
```

In another terminal in the same directory and environment, start the Explorer.

```bash
python -m uvicorn arctic_demo.explorer:app --host 127.0.0.1 --port 8111
```

Open [Explorer](http://127.0.0.1:8111/) or [the API documentation](http://127.0.0.1:8100/docs). Set `LOCAL = True` in the notebook or use `ArcticClient(local=True)`. Stop each local server with Ctrl+C. Restart the service to confirm that the data persists.

Run `python -m pytest -q` from this directory to test the Explorer, gateway, access checks, versioned reads, paging, date bounds, append rules and recovery. Tests use temporary local storage and a simulated Datatailr Blob client.


## Measure a synthetic workload

With the local service running and development dependencies installed, run `python benchmark.py`. For a disposable DEV deployment use `python benchmark.py --dev` after checking the active session and service name. Each run **writes a new benchmark library** and leaves it in that store.

The script generates four strike partitions per contract across ten products and twelve expirations, checks all 120,000 option rows, reconstructs 1,000 backtest days and verifies version-linked P&L. It prints elapsed times and compares uncompressed and Zstandard Parquet exports in memory. These export sizes do not measure Blob storage use. Measure deployed performance separately from local runs.
