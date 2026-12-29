# Workflow Orchestrator

This example starts a Datatailr workflow when the workflows that it depends on finish. The workflows do not know each other. Each one announces its result, and a small service decides what runs next from a set of trigger files.

There is no message bus and no database. Triggers, messages and run records are JSON files in Datatailr blob storage. A message is a file, so it waits while the service is down.

```
sample_load_prices-daily
    ├──> sample_build_features-daily ─────┐
    └──> sample_compute_volatility-daily ─┴──> sample_predict-daily ──> sample_report-daily
```

The sample chain runs for two products. `sample_load_prices-daily` sends one message for each product, each message starts two workflows, and `sample_predict-daily` waits for both of them. `sample_report-daily` runs once for each date, after the predictions of both products.

The Workflow Rules app shows and changes these dependencies:

![The Workflow Rules app with the rules of the sample chain](./screenshot.png)

## Run the sample

You need Python 3.11 or later, the `datatailr` package version 0.2.33 or later, and a connection to a Datatailr installation (`datatailr setup-cli`).

1. In this folder, run `python deploy.py`. It copies the triggers, saves the five workflows, and deploys the service and the Workflow Rules app to the `dev` environment.
2. Wait until the image builds end. `dt job ls` shows the state `ready` for the workflows.
3. Run `python deploy.py run`. It starts `sample_load_prices-daily` only.
4. Open `https://<your Datatailr address>/job/dev/workflow-orchestrator/` in the browser. The status page shows seven runs that end with the status `completed` after about four minutes.
5. Open the Workflow Rules app from the Datatailr launcher to see and change the rules.

The two products run one after the other, because Datatailr runs one instance of a workflow at a time.

## Use it for your workflows

### 1. Announce the result

Call `publish` in the last task of the workflow, after the results are saved:

```python
from workflow_orchestrator.orchestrator import publish

@task()
def announce(key):
    publish("build_features-daily", date=key["date"], product=key["product"])
```

If the message cannot be stored, the task fails. If you send a `date`, it must have the form `YYYY-MM-DD`. It becomes the run date of the next workflow.

### 2. Add a trigger

The easiest way is the Workflow Rules app, which calls a trigger a rule. The app suggests the names of the deployed workflows. It refuses a rule that makes workflows wait for each other. It also keeps a record of each change, with the name of the person and the old rule.

A trigger is a JSON file, so you can also write it in the repo. Add one file to `triggers/` for each workflow to start:

```json
{
  "job_to_start": "predict-daily",
  "run_key": ["date", "product"],
  "when_all_finished": [
    {"job": "build_features-daily", "match": {"status": "finished"}},
    {"job": "compute_volatility-daily", "match": {"status": "finished"}}
  ]
}
```

| Field | Meaning |
|---|---|
| `job_to_start` | The workflow to start. One workflow has one trigger file. |
| `run_key` | The message fields that identify one run. The workflow starts one time for each combination of values. Inputs belong together only if all these values are equal. |
| `when_all_finished` | The messages that must arrive first. `match` lists the fields and values that a message must contain. |

A field can be nested. For example, `"details.config"` in `run_key` reads `config` inside `details`, and `match` accepts nested objects. If one message matches several trigger files, it starts several workflows. A trigger can also name the same workflow twice, each time with a different `match`. `triggers/sample_report-daily.json` uses this to wait for all products of one date.

The service uses the triggers in blob storage, and the app changes them there. Use these commands to keep the repo and blob storage equal:

| Command | Result |
|---|---|
| `python deploy.py triggers` | Adds the triggers that are missing in blob storage. It keeps the ones that exist and names each difference. |
| `python deploy.py triggers --replace` | Makes blob storage equal to the folder. This overwrites and removes changes from the app. |
| `python deploy.py pull` | Makes the folder equal to blob storage, for example to commit the changes from the app. |

The service reads a changed trigger in its next cycle. It keeps the other triggers in memory, so many triggers do not make a cycle slower. A change does not affect runs that are already queued or started. The service compares each waiting run with the changed trigger. If you add a workflow to a trigger, only its messages that arrive after the change count.

### 3. Read the request

A Datatailr start carries a run date and no other parameters. The started workflow reads the rest from its run record:

```python
from workflow_orchestrator.orchestrator import current_request

@task()
def predict():
    request = current_request("predict-daily")
    request["key"]       # {"date": "2026-01-31", "product": "gas"}
    request["messages"]  # the messages that the run waited for
```

The function raises `LookupError` if a person started the workflow by hand.

## What happens when something fails

| Problem | Result |
|---|---|
| The service is down | Messages wait in blob storage. The service handles them after it starts. |
| The same message arrives twice | The second one changes nothing. |
| The workflow to start is busy | The run stays `queued` until the workflow is free. |
| A workflow fails or crashes | Nothing downstream starts. The log and the status page show the failure. |
| A trigger file is invalid | The messages of workflows wait until the file is correct. `rerun` and `dismiss` still work. |
| A message has no value for the run key | The message goes to `rejected/` with the reason. |
| The service stops during a start | The service compares its record with the actual Datatailr runs. |
| Nobody can tell if a start happened | The run becomes `unknown`, and the workflow starts no more runs until a person decides. |

The last case is deliberate. A second start can be worse than a late one, for example when the workflow sends orders. Look at the runs of the workflow in Datatailr, and then use one of these commands:

```bash
python manage.py list               # runs that are open or failed
python manage.py rerun <record>     # start this run again
python manage.py dismiss <record>   # never start this run, or accept its failure
```

`rerun` also works for a completed run, for example after a correction of the source data. The workflow then sends its message again, but later workflows that already ran do not repeat. Rerun each of them.

Every problem that needs attention is an `ERROR` line in the service log that contains the word `ALERT`. Connect your alert channel to that word.

The API page of the service explains the rules and each run status. Open the service in the Datatailr launcher and select **API reference**.

## How it works

The files are in the folder `workflow_orchestrator/<environment>/` of the user data bucket:

| Path | Content | Writer |
|---|---|---|
| `triggers/` | One file for each trigger | The app and `deploy.py` |
| `rule_changes/` | One file for each change in the app | The app |
| `messages/` | New messages | Workflows and `manage.py` |
| `runs/` | One record for each workflow and run key | The service |
| `processed/` | Handled messages | The service |
| `rejected/` | Messages that could not be used, with the reason | The service |
| `owner.json` | The service instance that can write | The service |

Every five seconds, the service reads new messages, updates the run records and starts the workflows that are ready. It saves a record as `starting` before it calls Datatailr, so a crash cannot hide a start. It moves a message to `processed/` only after all records are saved. If it stops between two steps, it repeats the message, and the records show what is already done.

Blob storage has no operation that writes a file only if it does not exist. For this reason, one service instance is the only writer of `runs/`. A new instance writes its id to `owner.json`, and an older instance then stops before its next save. The new instance waits 15 seconds before it loads the records, so it does not miss the last save of the older one.

```
workflow_orchestrator/
├── orchestrator/
│   ├── engine.py      # messages -> run records -> starts
│   ├── triggers.py    # trigger files: validation and matching
│   ├── messages.py    # publish() and current_request()
│   ├── jobs.py        # lists and starts Datatailr workflows
│   ├── store.py       # JSON files in blob storage
│   ├── service.py     # main(port): the loop and the status page
│   └── api_docs.py    # the text of the API page
├── rules_app/         # the Workflow Rules app: FastAPI and one page
├── triggers/          # the trigger files of the sample
├── workflows/         # the sample workflows
├── tests/
├── deploy.py
└── manage.py
```

## Configuration

Set these environment variables on the service. `ORCHESTRATOR_ROOT` must have the same value in the workflows and in the shell that runs `deploy.py` and `manage.py`.

| Variable | Default | Meaning |
|---|---|---|
| `ORCHESTRATOR_POLL_SECONDS` | `5` | Time between two cycles |
| `ORCHESTRATOR_CONFIRM_SECONDS` | `120` | Time after which an unconfirmed start becomes `unknown` |
| `ORCHESTRATOR_ROOT` | `workflow_orchestrator` | Folder in blob storage |

To use another environment, promote the workflows, the service and the app, and then run `python deploy.py triggers prod`.

By default, only the user that deploys the service and the Workflow Rules app can open them. To open both for a group, set `ORCHESTRATOR_GROUP` to the name of the group in the shell that runs `deploy.py`:

```bash
ORCHESTRATOR_GROUP=analysts python deploy.py
```

Each member of the group can then change the rules. Only the user that deploys can stop, change or promote the service and the app. Set the variable in each deployment, because a deployment without it closes the access again.

The user that runs the service needs permission to operate the workflows. The users that run the workflows need read and write permission on the blob folder.

## Limits

- Runs of one workflow wait for each other. If you have many products, send one message for all of them and split the work inside the workflow.
- The service reports a crashed workflow only if a trigger file names it, and only within 24 hours.
- The service reads all files in `runs/` when it starts. Delete old files when the start becomes slow. A deleted record lets the same run start again if its messages are repeated.

## Tests

```bash
pip install -r requirements.txt -r requirements-dev.txt
python -m pytest tests
```

The tests need no Datatailr installation. One test stops the service before and after every single write and start of the sample chain, restarts it, and makes sure that no start is lost and none happens twice.
