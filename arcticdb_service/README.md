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

The script deploys two jobs in DEV. The SDK gives access to the deploying user by default. The numeric user ID in the names lets several users try the template on the same installation.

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

## Storage and limits

- The service runs a single writer. ArcticDB uses the S3 interface on a loopback socket in the same container. A separate Python process translates requests into Datatailr Blob operations. The gateway adapts the [Neon Postgres example](https://github.com/Datatailr/datatailr-examples/tree/main/neon_postgres/s3_gateway) and is included here so the template works on its own.
- The gateway stores objects under `arcticdb-<user-id>-dev/` in the platform user-data bucket. Redeploying the service leaves the stored data in place. Keep this prefix exclusive to this service. Do not promote the sample with the same prefix or run multiple writers against it.
- Service access and Blob permissions are separate. Check the underlying Blob ACLs before using private data. Keep the unauthenticated S3 gateway on loopback. The Explorer calls the service as the app owner, so keep the app owner-only.
- The API accepts up to 50,000 rows per write, subject to ingress limits. It exchanges scalar columns as JSON and reserves `ts` for UTC timestamps. Nested Python objects and exact pandas dtype preservation are outside the example. The Explorer requests at most 1,000 rows per page using ArcticDB row ranges. From Python, use `db.read_page("market_demo", "NORTH", version=1, page=0)` for the newest page as JSON. For DataFrames, `db.read()` loads the selected interval in memory. Supply date bounds for large series.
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
