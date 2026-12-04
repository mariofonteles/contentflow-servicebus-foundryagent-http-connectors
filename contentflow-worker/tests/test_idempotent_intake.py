"""Tests for idempotent intake: each input key is processed once per pipeline, and each task runs once.

- IdempotencyStore claims, completes and releases keys (against an in-memory container with ETags).
- InputSourceWorker claims the keys of a batch before it queues the task, drops duplicates and settles
  the whole batch; inputs that return no keys never touch the store.
- ContentProcessingWorker keeps its message invisible while a task runs, does not run a task twice, and
  completes or releases the task's claims when the run ends.

Run from ``contentflow-worker`` with the library and the worker on the path:

    PYTHONPATH=<repo>/contentflow-lib:<repo>/contentflow-worker python -m pytest tests -q

The worker modules import Azure SDK packages that are not needed here; a missing one is replaced by an
empty stand-in for the duration of the module's tests.
"""

import asyncio
import json
import sys
import threading
import time
import types
from datetime import datetime, timedelta, timezone

import pytest
from azure.core import MatchConditions
from azure.cosmos.exceptions import (
    CosmosAccessConditionFailedError,
    CosmosResourceExistsError,
    CosmosResourceNotFoundError,
)

from contentflow.models import Content, ContentIdentifier


@pytest.fixture(scope="module")
def worker_modules():
    with pytest.MonkeyPatch.context() as patch:
        try:
            import azure.storage.queue  # noqa: F401
        except ImportError:
            stand_in = types.ModuleType("azure.storage.queue")
            stand_in.QueueClient = object
            stand_in.QueueMessage = object
            patch.setitem(sys.modules, "azure.storage.queue", stand_in)

        from app import idempotency
        from app.worker.processing_worker import ContentProcessingWorker
        from app.worker.source_worker import InputSourceWorker

        yield types.SimpleNamespace(
            idempotency=idempotency, source=InputSourceWorker, processing=ContentProcessingWorker
        )


class FakeContainer:
    """In-memory Cosmos DB container (partition key /id) with ETags and match conditions."""

    def __init__(self, missing: bool = False):
        self.items = {}
        self.missing = missing
        self.version = 0
        self.before_replace = None

    def _stamp(self, body):
        self.version += 1
        return {**body, "_etag": f'"{self.version}"'}

    def _check(self, item, etag, match_condition):
        if self.missing or item not in self.items:
            raise CosmosResourceNotFoundError(status_code=404, message="not found")
        if match_condition == MatchConditions.IfNotModified and self.items[item]["_etag"] != etag:
            raise CosmosAccessConditionFailedError(status_code=412, message="precondition failed")

    def create_item(self, body):
        if self.missing:
            raise CosmosResourceNotFoundError(status_code=404, message="container not found")
        if body["id"] in self.items:
            raise CosmosResourceExistsError(status_code=409, message="conflict")
        self.items[body["id"]] = self._stamp(body)
        return dict(self.items[body["id"]])

    def read_item(self, item, partition_key):
        self._check(item, None, None)
        return dict(self.items[item])

    def replace_item(self, item, body, etag=None, match_condition=None):
        if self.before_replace:
            self.before_replace()
        self._check(item, etag, match_condition)
        self.items[item] = self._stamp(body)
        return dict(self.items[item])

    def upsert_item(self, body):
        self.items[body["id"]] = self._stamp(body)
        return dict(self.items[body["id"]])

    def delete_item(self, item, partition_key, etag=None, match_condition=None):
        self._check(item, etag, match_condition)
        del self.items[item]


class FakeCosmosClient:
    def __init__(self, containers):
        self.containers = containers

    def get_database_client(self, name):
        return self

    def get_container_client(self, name):
        return self.containers[name]


SETTINGS = dict(
    COSMOS_DB_NAME="contentflow",
    COSMOS_DB_CONTAINER_IDEMPOTENCY="content_idempotency",
    COSMOS_DB_CONTAINER_VAULT_EXECUTIONS="vault_executions",
    MAX_TASK_RETRIES=3,
    QUEUE_VISIBILITY_TIMEOUT_SECONDS=300,
)


def _item(unique_id: str, key=None) -> Content:
    return Content(id=ContentIdentifier(canonical_id=unique_id, unique_id=unique_id), data={"key": key})


def _store(worker_modules, container=None):
    return worker_modules.idempotency.IdempotencyStore(container or FakeContainer(), "content_idempotency", "w1")


# ---------------------------------------------------------------------------
# IdempotencyStore
# ---------------------------------------------------------------------------

def test_a_new_key_is_claimed_without_storing_its_value(worker_modules):
    container = FakeContainer()
    store = _store(worker_modules, container)

    rid = store.claim("p1", 'fields:["E-1"]', "exec_1", lease_seconds=60)

    assert rid == worker_modules.idempotency.record_id("p1", 'fields:["E-1"]')
    record = container.items[rid]
    assert (record["status"], record["execution_id"], record["ttl"]) == ("in_progress", "exec_1", 60)
    assert "E-1" not in json.dumps(container.items)


def test_a_claimed_or_completed_key_is_a_duplicate(worker_modules):
    store = _store(worker_modules)
    rid = store.claim("p1", "message:m-1", "exec_1", lease_seconds=60)

    assert store.claim("p1", "message:m-1", "exec_2", lease_seconds=60) is None
    assert store.claim("p2", "message:m-1", "exec_3", lease_seconds=60) is not None

    store.complete([rid], "exec_1", retention_seconds=600)
    much_later = datetime.now(timezone.utc) + timedelta(days=1)
    assert store.claim("p1", "message:m-1", "exec_4", lease_seconds=60, now=much_later) is None


def test_complete_remembers_the_key_for_the_retention(worker_modules):
    container = FakeContainer()
    store = _store(worker_modules, container)
    rid = store.claim("p1", "message:m-1", "exec_1", lease_seconds=60)

    store.complete([rid], "exec_1", retention_seconds=600)

    record = container.items[rid]
    assert (record["status"], record["ttl"], record["pipeline_id"]) == ("completed", 600, "p1")


def test_an_expired_lease_is_taken_over_once(worker_modules):
    container = FakeContainer()
    store = _store(worker_modules, container)
    rid = store.claim("p1", "message:m-1", "exec_1", lease_seconds=60)
    later = datetime.now(timezone.utc) + timedelta(seconds=120)

    assert store.claim("p1", "message:m-1", "exec_2", lease_seconds=60, now=later) == rid
    assert container.items[rid]["execution_id"] == "exec_2"

    # Another worker takes it over between our read and our replace: the claim is a duplicate
    even_later = later + timedelta(seconds=120)

    def other_worker_wins():
        container.items[rid] = container._stamp({**container.items[rid], "execution_id": "exec_x"})

    container.before_replace = other_worker_wins
    assert store.claim("p1", "message:m-1", "exec_3", lease_seconds=60, now=even_later) is None
    assert container.items[rid]["execution_id"] == "exec_x"


def test_release_deletes_only_the_executions_in_progress_claim(worker_modules):
    container = FakeContainer()
    store = _store(worker_modules, container)
    mine = store.claim("p1", "message:a", "exec_1", lease_seconds=60)
    done = store.claim("p1", "message:b", "exec_1", lease_seconds=60)
    store.complete([done], "exec_1", retention_seconds=600)

    store.release([mine, done], "exec_other")
    assert set(container.items) == {mine, done}

    store.release([mine, done, "unknown"], "exec_1")
    assert set(container.items) == {done}
    assert store.claim("p1", "message:a", "exec_2", lease_seconds=60) == mine


def test_a_missing_container_raises(worker_modules):
    store = _store(worker_modules, FakeContainer(missing=True))

    with pytest.raises(worker_modules.idempotency.IdempotencyStoreError, match="content_idempotency"):
        store.claim("p1", "message:m-1", "exec_1", lease_seconds=60)


# ---------------------------------------------------------------------------
# InputSourceWorker: claims before the hand-off
# ---------------------------------------------------------------------------

class KeyedInput:
    """Input executor stand-in: the key is data.key (None for inputs that return no keys)."""

    idempotency_lease_seconds = 60
    idempotency_retention_seconds = 600

    def __init__(self):
        self.acks = []

    def idempotency_key(self, content):
        return content.data.get("key")

    async def acknowledge_batch(self, items, success, error=None):
        self.acks.append(([i.id.unique_id for i in items], success))

    async def end_crawl(self):
        pass


def _source_worker(worker_modules, batches, store=None, fail_task=False):
    worker = worker_modules.source(worker_id=1, settings=types.SimpleNamespace(**SETTINGS), stop_event=threading.Event())
    executor = KeyedInput()
    tasks, skipped = [], []

    async def crawl(**_):
        worker._active_input_executor = executor
        for batch in batches:
            yield batch

    def create_task(pipeline, content, executor_id, **kwargs):
        if fail_task:
            raise RuntimeError("queue unavailable")
        tasks.append(([c.id.unique_id for c in content], kwargs))

    worker._find_input_executor = lambda pipeline: {"id": "receive", "type": "fake"}
    worker._get_checkpoint = lambda pipeline_id, executor_id: None
    worker._save_checkpoint = lambda *args: None
    worker._execute_input_executor = crawl
    worker._create_processing_task = create_task
    worker._create_duplicates_skipped_execution_record = lambda pid, name, items: skipped.append(
        [c.id.unique_id for c in items]
    )
    if store is None:
        def no_store():
            raise AssertionError("the claim store must not be used")
        worker._idempotency_store = no_store
    else:
        worker._idempotency = store

    asyncio.run(worker._process_pipeline({"id": "p1", "name": "pipeline"}))
    return executor, tasks, skipped


def test_duplicates_are_dropped_and_the_whole_batch_is_settled(worker_modules):
    container = FakeContainer()
    store = _store(worker_modules, container)
    batches = [[_item("a", "k1"), _item("b", "k2")], [_item("c", "k1"), _item("d", "k3")], [_item("e", "k2")]]

    executor, tasks, skipped = _source_worker(worker_modules, batches, store)

    assert [ids for ids, _ in tasks] == [["a", "b"], ["d"]]
    first, second = (kwargs for _, kwargs in tasks)
    assert len(first["idempotency_record_ids"]) == 2 and first["idempotency_retention_seconds"] == 600
    for kwargs in (first, second):
        for rid in kwargs["idempotency_record_ids"]:
            assert container.items[rid]["execution_id"] == kwargs["execution_id"]
    assert skipped == [["c"], ["e"]]
    assert executor.acks == [(["a", "b"], True), (["c", "d"], True), (["e"], True)]


def test_claims_are_released_when_the_hand_off_fails(worker_modules):
    container = FakeContainer()
    store = _store(worker_modules, container)

    executor, tasks, _ = _source_worker(worker_modules, [[_item("a", "k1"), _item("b", "k2")]], store, fail_task=True)

    assert tasks == []
    assert container.items == {}
    assert executor.acks == [(["a", "b"], False)]


def test_a_missing_claim_container_hands_the_batch_back(worker_modules):
    store = _store(worker_modules, FakeContainer(missing=True))

    executor, tasks, _ = _source_worker(worker_modules, [[_item("a", "k1")]], store)

    assert tasks == []
    assert executor.acks == [(["a"], False)]


def test_inputs_without_keys_never_use_the_store(worker_modules):
    executor, tasks, skipped = _source_worker(worker_modules, [[_item("a"), _item("b")], [_item("a")]])

    assert [ids for ids, _ in tasks] == [["a", "b"], ["a"]]
    assert all(kwargs["idempotency_record_ids"] == [] for _, kwargs in tasks)
    assert skipped == []
    assert executor.acks == [(["a", "b"], True), (["a"], True)]


def test_the_task_carries_its_claims(worker_modules):
    worker = worker_modules.source(worker_id=1, settings=types.SimpleNamespace(**SETTINGS), stop_event=threading.Event())
    sent = []
    worker.queue_client = types.SimpleNamespace(send_content_processing_task=sent.append)
    worker._create_execution_record = lambda execution_id, task: None

    worker._create_processing_task(
        {"id": "p1", "name": "pipeline"}, [_item("a", "k1")], "receive",
        execution_id="exec_1", idempotency_record_ids=["r1"], idempotency_retention_seconds=600,
    )

    task = type(sent[0])(**json.loads(sent[0].model_dump_json()))
    assert (task.execution_id, task.idempotency_record_ids, task.idempotency_retention_seconds) == ("exec_1", ["r1"], 600)


# ---------------------------------------------------------------------------
# ContentProcessingWorker: each task runs once
# ---------------------------------------------------------------------------

class FakeQueue:
    def __init__(self, renew_fails=False):
        self.renew_fails = renew_fails
        self.renewals = 0
        self.deleted = []

    def parse_message(self, message):
        return types.SimpleNamespace(value="content_processing"), message.payload

    def update_message_visibility(self, message, visibility_timeout):
        if self.renew_fails:
            raise RuntimeError("the message was received by another worker")
        self.renewals += 1
        return types.SimpleNamespace(pop_receipt=f"receipt-{self.renewals}")

    def delete_message(self, message):
        self.deleted.append(message.pop_receipt)


def _processing_worker(worker_modules, outcome="completed", execution_status="pending", retry_count=0,
                       renew_fails=False, run_seconds=0.0, visibility_timeout=300, claimed=True):
    """Run one message through _process_message; returns the worker, the claims container and the runs."""
    settings = types.SimpleNamespace(**{**SETTINGS, "QUEUE_VISIBILITY_TIMEOUT_SECONDS": visibility_timeout})
    worker = worker_modules.processing(worker_id=1, settings=settings, stop_event=threading.Event())
    claims = FakeContainer()
    executions = FakeContainer()
    executions.upsert_item({"id": "exec_1", "status": execution_status})
    worker.cosmos_client = FakeCosmosClient({"content_idempotency": claims, "vault_executions": executions})
    worker.queue_client = FakeQueue(renew_fails)
    store = _store(worker_modules, claims)
    record_ids = [store.claim("p1", "message:m-1", "exec_1", lease_seconds=60)] if claimed else []
    if not claimed:
        def no_store():
            raise AssertionError("the claim store must not be used")
        worker._idempotency_store = no_store

    runs = []

    def run_pipeline(config, content, task):
        runs.append(task.task_id)
        time.sleep(run_seconds)
        if outcome == "error":
            raise RuntimeError("pipeline crashed")
        return types.SimpleNamespace(status=outcome, error=None if outcome == "completed" else "step failed")

    worker._get_pipeline = lambda pipeline_id: {"id": pipeline_id, "yaml": ""}
    worker._run_pipeline = run_pipeline
    worker._get_vault_should_save_output = lambda vault_id: False
    worker._save_execution_output = lambda *args, **kwargs: None

    payload = {
        "task_id": "task_1", "pipeline_id": "p1", "pipeline_name": "pipeline", "execution_id": "exec_1",
        "content": [_item("a", "k1").model_dump()], "retry_count": retry_count, "max_retries": 3,
        "idempotency_record_ids": record_ids, "idempotency_retention_seconds": 600,
    }
    message = types.SimpleNamespace(id="msg_1", pop_receipt="receipt-0", payload=payload)
    worker._process_message(message)
    return worker, claims, runs


def test_a_message_received_by_another_worker_is_left_alone(worker_modules):
    worker, claims, runs = _processing_worker(worker_modules, renew_fails=True)

    assert runs == [] and worker.queue_client.deleted == []
    assert [r["status"] for r in claims.items.values()] == ["in_progress"]


def test_a_completed_execution_is_not_run_again(worker_modules):
    worker, _, runs = _processing_worker(worker_modules, execution_status="completed")

    assert runs == [] and worker.queue_client.deleted == ["receipt-1"]


def test_a_completed_run_completes_its_claims(worker_modules):
    worker, claims, runs = _processing_worker(worker_modules)

    assert runs == ["task_1"] and worker.queue_client.deleted == ["receipt-1"]
    [record] = claims.items.values()
    assert (record["status"], record["ttl"]) == ("completed", 600)


@pytest.mark.parametrize("case", [{"outcome": "failed"}, {"retry_count": 3}])
def test_a_failed_run_releases_its_claims(worker_modules, case):
    worker, claims, _ = _processing_worker(worker_modules, **case)

    assert claims.items == {}
    assert worker.queue_client.deleted == ["receipt-1"]


def test_a_run_that_raises_keeps_its_claims_for_the_retry(worker_modules):
    worker, claims, runs = _processing_worker(worker_modules, outcome="error")

    assert runs == ["task_1"] and worker.queue_client.deleted == []
    assert [r["status"] for r in claims.items.values()] == ["in_progress"]


def test_tasks_without_claims_never_use_the_store(worker_modules):
    worker, _, runs = _processing_worker(worker_modules, claimed=False)

    assert runs == ["task_1"] and worker.queue_client.deleted == ["receipt-1"]


def test_the_message_stays_invisible_during_a_long_run(worker_modules):
    worker, _, _ = _processing_worker(worker_modules, run_seconds=2.5, visibility_timeout=3)

    queue = worker.queue_client
    assert queue.renewals >= 2  # one before the run, at least one while it runs
    assert queue.deleted == [f"receipt-{queue.renewals}"]
