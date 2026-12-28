"""The orchestrator against a normal day, and against everything that goes wrong."""

import pytest

from workflow_orchestrator.orchestrator.engine import NotOwner, Orchestrator
from workflow_orchestrator.orchestrator.jobs import StartRefused
from workflow_orchestrator.orchestrator.messages import current_request, publish, send
from workflow_orchestrator.orchestrator.store import BlobStore

from .fakes import Clock, Crash, CrashPoint, FakeBlob, FakeJobs

DATE = "2026-01-31"


def trigger(job, *inputs, key=("date", "product")):
    return {
        "job_to_start": job,
        "run_key": list(key),
        "when_all_finished": [{"job": i, "match": {"status": "finished"}} for i in inputs],
    }


CHAIN = [
    trigger("features", "load"),
    trigger("volatility", "load"),
    trigger("predict", "features", "volatility"),
]


class World:
    def __init__(self, triggers=CHAIN):
        self.crash = CrashPoint()
        self.blob = FakeBlob(self.crash)
        self.jobs = FakeJobs(self.crash)
        self.clock = Clock()
        self.store = BlobStore("dev", blob=self.blob)
        for t in triggers:
            self.store.write(f"triggers/{t['job_to_start']}.json", t)
        self.restart()

    def restart(self):
        self.orchestrator = Orchestrator(self.store, self.jobs, clock=self.clock)
        self.orchestrator.claim()
        self.orchestrator.load()

    def step(self, times=1):
        for _ in range(times):
            self.orchestrator.step()
            self.clock.forward(5)

    def publish(self, job, product="gas", **fields):
        publish(job, store=self.store, date=DATE, product=product, **fields)

    def record(self, job, product="gas"):
        found = [r for r in self.orchestrator.records.values() if r["job"] == job and r["key"]["product"] == product]
        assert len(found) == 1, found
        return found[0]

    def started(self, job):
        return sum(1 for name, _ in self.jobs.starts if name == job)


@pytest.fixture
def world():
    return World()


def test_one_message_starts_several_workflows_with_the_run_date(world):
    world.publish("load")
    world.step()
    assert sorted(world.jobs.starts) == [("features", DATE), ("volatility", DATE)]


def test_a_workflow_waits_for_all_inputs(world):
    world.publish("features")
    world.step(3)
    assert world.record("predict")["status"] == "waiting"
    assert world.started("predict") == 0
    world.publish("volatility")
    world.step()
    assert world.started("predict") == 1


def test_inputs_of_different_run_keys_do_not_combine(world):
    world.publish("features", product="gas")
    world.publish("volatility", product="oil")
    world.step(3)
    assert world.started("predict") == 0


def test_two_products_run_one_after_the_other(world):
    world.publish("load", product="gas")
    world.publish("load", product="oil")
    world.step(3)
    assert world.started("features") == 1
    assert world.record("features", "gas")["status"] == "running"
    assert world.record("features", "oil")["status"] == "queued"
    world.jobs.finish("features")
    world.step(2)
    assert world.started("features") == 2
    assert world.record("features", "gas")["status"] == "completed"
    assert world.record("features", "oil")["status"] == "running"


def test_a_failed_product_does_not_block_the_next_one(world):
    world.publish("load", product="gas")
    world.publish("load", product="oil")
    world.step()
    world.jobs.finish("features", "failed")
    world.step(2)
    assert world.record("features", "gas")["status"] == "failed"
    assert world.record("features", "oil")["status"] == "running"


@pytest.mark.parametrize("finished", [False, True])
def test_a_repeated_message_starts_nothing(world, finished):
    world.publish("load")
    world.step(2)
    if finished:
        world.jobs.finish("features")
        world.step()
    world.publish("load")
    world.step(3)
    assert world.started("features") == 1


def test_messages_wait_while_the_orchestrator_is_down(world):
    world.publish("load", product="gas")
    world.publish("load", product="oil")
    world.restart()
    world.step()
    assert world.started("features") == 1
    assert not world.store.list("messages")
    assert len(world.store.list("processed")) == 2


def test_a_busy_workflow_is_not_started(world):
    world.jobs.add("features", "running")  # a person started it
    world.publish("load")
    world.step(3)
    assert world.started("features") == 0
    assert world.record("features")["status"] == "queued"
    world.jobs.finish("features")
    world.step(2)
    assert world.started("features") == 1


def test_a_refused_start_returns_to_the_queue(world):
    world.publish("load")
    start = world.jobs.start
    world.jobs.start = lambda job, date: (_ for _ in ()).throw(StartRefused("already starting, running"))
    world.step()
    assert world.record("features")["status"] == "queued"
    world.jobs.start = start
    world.step(2)
    assert world.record("features")["status"] == "running"


def test_a_crashed_workflow_starts_nothing_and_is_reported(world, caplog):
    world.publish("load")
    world.step(2)
    world.jobs.finish("features", "out_of_memory")
    world.step()
    assert world.record("features")["status"] == "failed"
    assert "ALERT" in caplog.text and "out_of_memory" in caplog.text
    assert world.started("predict") == 0


def test_a_crashed_source_workflow_is_reported_once(world, caplog):
    run = world.jobs.add("load", "failed", submitted=world.clock())
    for _ in range(3):
        world.step()
        world.clock.forward(120)
    assert ("load", run) in world.orchestrator.failures
    assert caplog.text.count(f"load failed: run {run}") == 1


def test_a_lost_answer_does_not_start_twice(world):
    world.jobs.lose_answer = True
    world.publish("load")
    world.step(40)
    assert world.started("features") == 1
    assert world.record("features")["status"] == "running"


def test_a_start_without_result_waits_for_a_person(world, caplog):
    world.jobs.lose_request = True
    world.publish("load")
    world.step(40)
    world.jobs.lose_request = False
    world.step(40)
    record = world.record("features")
    assert record["status"] == "unknown" and world.started("features") == 0
    assert "needs a decision" in caplog.text
    send({"command": "rerun", "record": record["id"]}, world.store)
    world.step(2)
    assert world.started("features") == 1
    assert world.record("features")["status"] == "running"


def test_a_forced_rerun_starts_again_and_keeps_the_history(world):
    world.publish("load")
    world.step(2)
    world.jobs.finish("features")
    world.step()
    first = world.record("features")
    send({"command": "rerun", "record": first["id"]}, world.store)
    world.step(2)
    record = world.record("features")
    assert world.started("features") == 2
    assert record["attempt"] == 2 and record["past_attempts"][0]["run_id"] == first["run_id"]


def test_dismiss_stops_waiting(world):
    world.publish("features")
    world.step()
    send({"command": "dismiss", "record": world.record("predict")["id"]}, world.store)
    world.publish("volatility")
    world.step(3)
    assert world.record("predict")["status"] == "dismissed" and world.started("predict") == 0


def test_dismiss_accepts_a_failure(world):
    world.publish("load")
    world.step(2)
    world.jobs.finish("features", "failed")
    world.step()
    send({"command": "dismiss", "record": world.record("features")["id"]}, world.store)
    world.step(2)
    assert world.record("features")["status"] == "dismissed" and world.started("features") == 1


def test_an_impossible_command_is_rejected(world):
    world.publish("load")
    world.step(2)
    send({"command": "rerun", "record": world.record("features")["id"]}, world.store)
    send({"command": "rerun", "record": "nothing"}, world.store)
    world.step()
    assert world.started("features") == 1 and len(world.store.list("rejected")) == 2


def test_messages_wait_while_a_trigger_is_invalid(world):
    world.store.write("triggers/bad.json", {"job_to_start": "x"})
    world.publish("load")
    world.step(2)
    assert "triggers" in world.orchestrator.problems and len(world.store.list("messages")) == 1
    world.store.delete("triggers/bad.json")
    world.step()
    assert not world.orchestrator.problems and world.started("features") == 1


def test_a_message_without_the_run_key_is_rejected_with_the_reason(world):
    publish("load", store=world.store, date=DATE)
    world.step()
    (name,) = world.store.list("rejected")
    assert "product" in world.store.read(name)["reason"]


def test_a_broken_file_does_not_stop_the_others(world):
    world.blob.files["workflow_orchestrator/dev/messages/0.json"] = (0, b"{")
    world.publish("load")
    world.step()
    assert world.started("features") == 1 and len(world.store.list("rejected")) == 1


def test_a_broken_workflow_does_not_stop_the_others(world):
    world.jobs.broken.add("features")
    world.publish("load")
    world.step(2)
    assert world.started("volatility") == 1 and "job features" in world.orchestrator.problems
    world.jobs.broken.clear()
    world.step()
    assert world.started("features") == 1


def test_only_the_newest_instance_works(world):
    old = world.orchestrator
    world.restart()
    world.publish("load")
    with pytest.raises(NotOwner):
        old.step()
    assert not world.jobs.starts


def test_a_run_key_can_use_a_nested_field():
    world = World([trigger("report", "load", key=("date", "product", "details.config"))])
    world.publish("load", details={"config": "a"})
    world.publish("load", details={"config": "b"})
    world.step(2)
    world.jobs.finish("report")
    world.step(2)
    assert world.started("report") == 2


def test_the_started_workflow_reads_its_own_request(world, monkeypatch):
    world.publish("load", product="gas")
    world.publish("load", product="oil")
    world.step()  # the start call returned, the orchestrator does not know the run id yet
    run = world.jobs.all["features"][-1].id
    monkeypatch.setenv("DATATAILR_BATCH_RUN_ID", str(run))
    monkeypatch.setenv("DATATAILR_BATCH_ARG_ORIGINAL_RUN_ID", "-1")  # what Datatailr sets for a first run
    assert current_request("features", world.store)["key"] == {"date": DATE, "product": "gas"}
    world.step()
    world.jobs.finish("features", "failed")
    world.step(2)
    assert world.record("features", "oil")["status"] == "running"
    # A person reruns the failed gas run while the oil record is the newest one.
    monkeypatch.setenv("DATATAILR_BATCH_RUN_ID", "9999")
    monkeypatch.setenv("DATATAILR_BATCH_ARG_ORIGINAL_RUN_ID", str(run))
    assert current_request("features", world.store)["key"]["product"] == "gas"
    # A run that a person started has no request.
    monkeypatch.setenv("DATATAILR_BATCH_ARG_ORIGINAL_RUN_ID", "-1")
    with pytest.raises(LookupError):
        current_request("features", world.store)


def drive(world):
    """Run the chain for two products. Finish each workflow and publish its result once."""
    finished = set()
    for product in ("gas", "oil"):
        world.publish("load", product=product)
    for _ in range(45):
        try:
            world.step()
        except Crash:
            world.crash.at = None
            world.clock.forward(300)  # the service is down for a while
            world.restart()
            continue
        for record in list(world.orchestrator.records.values()):
            if record["status"] == "running" and record["run_id"] not in finished:
                finished.add(record["run_id"])
                world.jobs.finish(record["job"])
                world.publish(record["job"], record["key"]["product"])


def operations():
    world = World()
    before = world.crash.count
    drive(world)
    assert sorted(world.jobs.starts) == sorted([(j, DATE) for j in ("features", "volatility", "predict")] * 2)
    assert {r["status"] for r in world.orchestrator.records.values()} == {"completed"}
    return before, world.crash.count


@pytest.mark.parametrize("after", [False, True], ids=["before", "after"])
def test_a_crash_at_any_operation_loses_nothing_and_starts_nothing_twice(after):
    first, last = operations()
    tested = unknown = 0
    for at in range(first + 1, last + 1):
        world = World()
        world.crash.at, world.crash.after = at, after
        try:
            drive(world)
        except Crash:
            continue  # the crash hit a publishing workflow, which then fails visibly
        tested += 1
        records = world.orchestrator.records.values()
        starts = {}
        for name, _ in world.jobs.starts:
            starts[name] = starts.get(name, 0) + 1
        assert all(count <= 2 for count in starts.values()), (at, starts)
        open_records = [r for r in records if r["status"] != "completed"]
        stuck = [r for r in open_records if r["status"] == "unknown"]
        unknown += len(stuck)
        # Either the whole chain completed, or one start waits for a person.
        assert len(stuck) == (1 if open_records else 0), (at, open_records)
        for record in records:
            runs = [r for r in records if r["run_id"] is not None and r["run_id"] == record["run_id"]]
            assert len(runs) <= 1, (at, runs)
    # Of the operations, 8 are messages from workflows. The orchestrator does the rest.
    assert tested == last - first - 8
    # A person is needed only if the crash falls between saving a record and its start call.
    # That is one moment for each of the 6 starts, seen from both of its sides.
    assert unknown == 6


def trigger_reads(world):
    reads = [name.rsplit("/", 1)[-1] for name in world.blob.reads if "/triggers/" in name]
    world.blob.reads.clear()
    return sorted(reads)


def test_a_cycle_reads_only_new_and_changed_triggers():
    world = World()
    world.step(2)  # the second read makes sure that no write in the same second was missed
    assert len(trigger_reads(world)) == 6
    world.step(3)
    assert trigger_reads(world) == []

    world.store.write("triggers/volatility.json", trigger("volatility", "other"))
    world.store.write("triggers/report.json", trigger("report", "predict"))
    world.store.delete("triggers/predict.json")
    world.step()
    assert trigger_reads(world) == ["report.json", "volatility.json"]
    inputs = {t.job_to_start: [i.job for i in t.inputs] for t in world.orchestrator.triggers}
    assert inputs == {"features": ["load"], "volatility": ["other"], "report": ["predict"]}


def test_a_second_change_in_the_same_second_is_not_missed():
    world = World([trigger("b", "one")])
    world.step(3)
    world.store.write("triggers/b.json", trigger("b", "two"))
    world.step()
    world.blob.same_second = True
    world.store.write("triggers/b.json", trigger("b", "six"))  # same time and same size
    world.step()
    assert world.orchestrator.triggers[0].inputs[0].job == "six"


def test_an_invalid_trigger_is_read_again_until_it_is_corrected():
    world = World()
    world.step(3)
    world.store.write("triggers/report.json", {"job_to_start": "report"})
    trigger_reads(world)
    world.step(2)
    assert trigger_reads(world) == ["report.json", "report.json"] and "triggers" in world.orchestrator.problems
    world.store.write("triggers/report.json", trigger("report", "predict"))
    world.step()
    assert "triggers" not in world.orchestrator.problems and len(world.orchestrator.triggers) == 4


# --- a new instance, changed rules, and the list of problems -----------------


def test_an_old_instance_saves_nothing_after_a_takeover():
    world = World([trigger("c", "a", "b")])
    old = world.orchestrator
    world.publish("a")
    handle = old._handle_messages

    def takeover_in_the_middle(*args):
        world.restart()
        handle(*args)

    old._handle_messages = takeover_in_the_middle
    with pytest.raises(NotOwner):
        old.step()
    world.publish("b")
    world.step(2)
    assert world.started("c") == 1


def test_a_rule_that_loses_an_input_starts_the_run_that_waited_for_it():
    world = World([trigger("c", "a", "b")])
    world.publish("a")
    world.step(3)
    world.store.write("triggers/c.json", trigger("c", "a"))
    world.step(2)
    assert world.started("c") == 1


def test_a_message_still_counts_after_its_condition_changed():
    world = World([trigger("c", "a", "b")])
    world.publish("a", model="linear")
    world.step(3)
    changed = trigger("c", "a", "b")
    changed["when_all_finished"][0]["match"]["model"] = "linear"
    world.store.write("triggers/c.json", changed)
    world.step()
    world.publish("b")
    world.step(2)
    assert world.started("c") == 1
    assert len(world.record("c")["inputs"]) == 2  # each message once


def test_a_rule_that_changed_while_the_service_was_down_is_applied():
    world = World([trigger("c", "a", "b")])
    world.publish("a")
    world.step(3)
    world.store.write("triggers/c.json", trigger("c", "a"))
    world.restart()
    world.step(2)
    assert world.started("c") == 1


def test_a_changed_run_key_moves_the_messages_to_the_new_run():
    world = World([trigger("c", "a", "b")])
    world.publish("a")
    world.step(3)
    world.store.write("triggers/c.json", trigger("c", "a", "b", key=["date"]))
    world.step()
    world.publish("b", product="oil")
    world.step(2)
    statuses = {tuple(r["key"]): r["status"] for r in world.orchestrator.records.values()}
    assert statuses == {("date",): "running"}


def test_dismiss_works_while_a_trigger_is_invalid():
    world = World([trigger("b", "a")])
    world.publish("a", "gas")
    world.publish("a", "oil")
    world.step(3)
    world.store.write("triggers/bad.json", {"job_to_start": "x"})
    world.publish("a", "coal")
    queued = next(r for r in world.orchestrator.records.values() if r["status"] == "queued")
    send({"command": "dismiss", "record": queued["id"]}, world.store)
    world.step()
    world.jobs.finish("b")
    world.step(3)
    assert world.started("b") == 1
    assert len(world.store.list("messages")) == 1  # the message for coal waits


def test_an_old_expired_run_does_not_block_a_workflow():
    world = World([trigger("b", "a")])
    world.jobs.add("b", "expired")
    world.jobs.add("b", "completed")
    world.publish("a")
    world.step(2)
    assert world.started("b") == 1


def test_a_refused_start_after_an_expired_run_is_a_problem():
    world = World([trigger("b", "a")])
    world.jobs.add("b", "expired")
    world.publish("a")
    world.step(2)
    assert world.record("b")["status"] == "queued"
    assert "expired" in world.orchestrator.problems["job b"]


def test_a_problem_ends_with_the_run_or_the_rule():
    world = World([trigger("b", "a")])
    world.jobs.broken |= {"a", "b"}
    world.publish("a")
    world.step(2)
    assert set(world.orchestrator.problems) == {"job b", "input a"}
    send({"command": "dismiss", "record": world.record("b")["id"]}, world.store)
    world.store.delete("triggers/b.json")
    world.clock.forward(60)
    world.step(2)
    assert world.orchestrator.problems == {}


def test_a_failed_input_leaves_the_list_after_a_day():
    world = World([trigger("b", "a")])
    world.jobs.add("a", "failed", submitted=world.clock.now)
    world.step()
    assert len(world.orchestrator.failures) == 1
    world.clock.forward(25 * 3600)
    world.step()
    assert world.orchestrator.failures == {}


def test_a_rerun_does_not_report_the_old_failure_again():
    world = World([trigger("b", "a"), trigger("c", "b")])
    world.publish("a")
    world.step(3)
    world.jobs.finish("b", "failed")
    world.step(2)
    send({"command": "rerun", "record": world.record("b")["id"]}, world.store)
    world.step(3)
    world.jobs.finish("b")
    world.clock.forward(60)
    world.step(2)
    assert world.record("b")["status"] == "completed" and world.orchestrator.failures == {}
