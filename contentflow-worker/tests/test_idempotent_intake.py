"""Idempotent intake: each input key is processed once per pipeline.

- IdempotencyStore claims, completes and releases keys (ETag conditions, expired leases, races).
- The source worker claims the keys of a batch before it queues the task, skips items whose key is already
  processed or in progress, reports every batch to the input executor (acknowledge_batch) and ends each crawl
  (end_crawl); inputs that return no keys never touch the store.
- The processing worker completes the claims when the run completes and releases them when the run ends
  otherwise, so the same events can be sent again.
"""
import json
from datetime import datetime, timedelta, timezone

import pytest
from azure.cosmos.exceptions import CosmosResourceNotFoundError

from contentflow.models import Content, ContentIdentifier

from app.idempotency import IdempotencyStore, IdempotencyStoreError, record_id
from app.models import ContentProcessingTask
from fakes import FakeAzureQueue, FakeContainer
from test_processing_worker import Harness
from test_source_worker import FakeInput, FakeRegistry, make_worker, records, run_once, seed

CLAIMS = "content_idempotency"


def _store(container=None):
    return IdempotencyStore(container or FakeContainer(CLAIMS), CLAIMS, "w1")


def _keyed(name, key=None):
    return Content(id=ContentIdentifier(canonical_id=name, unique_id=name, source_name="sb", source_type="service_bus"),
                   data={"key": key})


# ---------------------------------------------------------------------------
# IdempotencyStore
# ---------------------------------------------------------------------------

def test_a_new_key_is_claimed_without_storing_its_value():
    container = FakeContainer(CLAIMS)

    rid = _store(container).claim("p1", 'fields:["E-1"]', "exec_1", lease_seconds=60)

    assert rid == record_id("p1", 'fields:["E-1"]')
    record = container.items[rid]
    assert (record["status"], record["execution_id"], record["ttl"]) == ("in_progress", "exec_1", 60)
    assert "E-1" not in json.dumps(container.items)


def test_a_claimed_or_completed_key_is_a_duplicate_per_pipeline():
    store = _store()
    rid = store.claim("p1", "message:m-1", "exec_1", lease_seconds=60)

    assert store.claim("p1", "message:m-1", "exec_2", lease_seconds=60) is None
    assert store.claim("p2", "message:m-1", "exec_3", lease_seconds=60) is not None

    store.complete([rid], "exec_1", retention_seconds=600)
    much_later = datetime.now(timezone.utc) + timedelta(days=1)
    assert store.claim("p1", "message:m-1", "exec_4", lease_seconds=60, now=much_later) is None


def test_an_expired_lease_is_taken_over_by_one_worker_only():
    container = FakeContainer(CLAIMS)
    store = _store(container)
    rid = store.claim("p1", "message:m-1", "exec_1", lease_seconds=60)
    later = datetime.now(timezone.utc) + timedelta(seconds=120)

    assert store.claim("p1", "message:m-1", "exec_2", lease_seconds=60, now=later) == rid
    assert container.items[rid]["execution_id"] == "exec_2"

    # Another worker takes the claim over between our read and our replace: ours is a duplicate
    replace = container.replace_item

    def other_worker_first(item, body, **kwargs):
        container.upsert_item({**container.items[item], "execution_id": "exec_x"})
        return replace(item, body, **kwargs)

    container.replace_item = other_worker_first
    even_later = later + timedelta(seconds=120)
    assert store.claim("p1", "message:m-1", "exec_3", lease_seconds=60, now=even_later) is None
    assert container.items[rid]["execution_id"] == "exec_x"


def test_release_deletes_only_the_executions_in_progress_claim():
    container = FakeContainer(CLAIMS)
    store = _store(container)
    mine = store.claim("p1", "message:a", "exec_1", lease_seconds=60)
    done = store.claim("p1", "message:b", "exec_1", lease_seconds=60)
    store.complete([done], "exec_1", retention_seconds=600)

    store.release([mine, done], "exec_other")
    assert set(container.items) == {mine, done}

    store.release([mine, done, "unknown"], "exec_1")
    assert set(container.items) == {done}
    assert container.items[done]["ttl"] == 600


def test_a_missing_container_raises():
    container = FakeContainer(CLAIMS)
    container.fail["create_item"] = CosmosResourceNotFoundError(status_code=404, message="container not found")

    with pytest.raises(IdempotencyStoreError, match=CLAIMS):
        _store(container).claim("p1", "message:m-1", "exec_1", lease_seconds=60)


# ---------------------------------------------------------------------------
# Source worker: claims, settlement hooks
# ---------------------------------------------------------------------------

class KeyedInput(FakeInput):
    """A queue-like input: the key is data.key (None means no key) and every hook call is recorded."""
    idempotency_lease_seconds = 60
    idempotency_retention_seconds = 600
    acks: list = []
    ended: list = []
    fail_hooks = False

    def idempotency_key(self, content):
        return content.data.get("key")

    async def acknowledge_batch(self, batch, succeeded, error=None):
        self.acks.append(([item.id.unique_id for item in batch], succeeded))
        if self.fail_hooks:
            raise RuntimeError("settlement failed")

    async def end_crawl(self):
        self.ended.append(True)
        if self.fail_hooks:
            raise RuntimeError("close failed")


class KeyedRegistry(FakeRegistry):
    def __init__(self, plan, fail_hooks=False):
        super().__init__(plan)
        self.fail_hooks = fail_hooks

    def create_executor_instance(self, executor_id, instance_config):
        executor = KeyedInput(id=instance_config.id, settings=instance_config.settings)
        executor.plan, executor.acks, executor.ended, executor.fail_hooks = self.plan, [], [], self.fail_hooks
        self.created.append(executor)
        return executor


def _source(cosmos, settings, plan, queue=None, fail_hooks=False):
    worker = make_worker(cosmos, settings, azure_queue=queue or FakeAzureQueue())
    worker.executor_registry = KeyedRegistry(list(plan), fail_hooks=fail_hooks)
    return worker


def _queued_tasks(queue):
    return [json.loads(m["content"])["payload"] for m in queue.messages.values()]


def test_items_whose_key_is_already_claimed_are_skipped_and_every_batch_is_acknowledged(cosmos, make_settings):
    seed(cosmos)
    queue = FakeAzureQueue()
    plan = [[_keyed("a", "k1"), _keyed("b", "k2")], [_keyed("c", "k1"), _keyed("d", "k3")], [_keyed("e", "k2")]]
    worker = _source(cosmos, make_settings(), plan, queue)

    run_once(worker)

    tasks = _queued_tasks(queue)
    assert sorted(len(t["content"]) for t in tasks) == [1, 2]
    claims = cosmos.container(CLAIMS).items
    for task in tasks:
        assert task["idempotency_retention_seconds"] == 600
        for rid in task["idempotency_record_ids"]:
            assert claims[rid]["execution_id"] == task["execution_id"]
    assert len(claims) == 3
    skipped = [r for r in records(cosmos) if "duplicate item(s)" in (r.get("status_message") or "")]
    assert sorted(r["number_of_items"] for r in skipped) == [1, 1]
    assert all(r["status"] == "completed" for r in skipped)
    executor = worker.executor_registry.created[0]
    assert executor.acks == [(["a", "b"], True), (["c", "d"], True), (["e"], True)]
    assert executor.ended == [True]


def test_claims_are_released_and_the_batch_handed_back_when_the_hand_off_fails(cosmos, make_settings):
    seed(cosmos)
    queue = FakeAzureQueue()
    queue.fail_send = True
    worker = _source(cosmos, make_settings(), [[_keyed("a", "k1"), _keyed("b", "k2")]], queue)

    run_once(worker)

    assert cosmos.container(CLAIMS).items == {}
    executor = worker.executor_registry.created[0]
    assert executor.acks == [(["a", "b"], False)]
    assert executor.ended == [True]


def test_a_missing_claim_container_hands_the_batch_back(cosmos, make_settings):
    seed(cosmos)
    cosmos.container(CLAIMS).fail["create_item"] = CosmosResourceNotFoundError(status_code=404, message="missing")
    queue = FakeAzureQueue()
    worker = _source(cosmos, make_settings(), [[_keyed("a", "k1")]], queue)

    run_once(worker)

    assert queue.messages == {}
    assert worker.executor_registry.created[0].acks == [(["a"], False)]


def test_inputs_without_keys_never_use_the_claim_store(cosmos, make_settings):
    seed(cosmos)
    queue = FakeAzureQueue()
    worker = _source(cosmos, make_settings(), [[_keyed("a"), _keyed("b")], [_keyed("a")]], queue)

    run_once(worker)

    assert CLAIMS not in cosmos.containers
    assert all(t["idempotency_record_ids"] == [] for t in _queued_tasks(queue))
    assert worker.executor_registry.created[0].acks == [(["a", "b"], True), (["a"], True)]


def test_end_crawl_runs_when_the_crawl_fails_and_hook_errors_never_break_it(cosmos, make_settings):
    seed(cosmos)
    queue = FakeAzureQueue()
    worker = _source(cosmos, make_settings(), [[_keyed("a")], RuntimeError("source unavailable")], queue,
                     fail_hooks=True)

    run_once(worker)

    executor = worker.executor_registry.created[0]
    assert executor.acks == [(["a"], True)]
    assert executor.ended == [True]
    assert len(queue.messages) == 1


# ---------------------------------------------------------------------------
# Processing worker: completing and releasing claims
# ---------------------------------------------------------------------------

def _enqueue_claimed(h, execution_id="exec_1", claimed=True):
    """Queue a task whose content key was claimed by the source worker."""
    record_ids = []
    if claimed:
        store = IdempotencyStore(h.cosmos.container(CLAIMS), CLAIMS, "source")
        record_ids = [store.claim("pipe-1", f"message:{execution_id}", execution_id, lease_seconds=3600)]
    content = [_keyed(f"{execution_id}-a", f"message:{execution_id}")]
    task = ContentProcessingTask(task_id=f"task_{execution_id}", pipeline_id="pipe-1", pipeline_name="invoices",
                                 execution_id=execution_id, vault_id="vault-1", content=content,
                                 executed_input_executor="discover", idempotency_record_ids=record_ids,
                                 idempotency_retention_seconds=600)
    h.cosmos.container("vault_executions").upsert_item({
        "id": execution_id, "pipeline_id": "pipe-1", "pipeline_name": "invoices", "vault_id": "vault-1",
        "status": "pending", "content": [], "attempts": 0,
    })
    h.queue.send_content_processing_task(task)
    return record_ids


def test_a_completed_run_remembers_its_keys_for_the_retention(cosmos, make_settings):
    h = Harness(cosmos, make_settings())
    [rid] = _enqueue_claimed(h)

    h.run_batch()

    assert h.record()["status"] == "completed"
    claim = cosmos.container(CLAIMS).items[rid]
    assert (claim["status"], claim["ttl"]) == ("completed", 600)


@pytest.mark.parametrize("behaviour, pipeline", [
    ("fail", {}),
    ("complete", {"approved_yaml": None, "approved_revision": None}),
])
def test_a_run_that_does_not_complete_releases_its_keys(cosmos, make_settings, behaviour, pipeline):
    h = Harness(cosmos, make_settings(), behaviour=behaviour)
    h.set_pipeline(**pipeline)
    _enqueue_claimed(h)

    h.run_batch()

    assert h.record()["status"] in ("failed", "skipped")
    assert cosmos.container(CLAIMS).items == {}


def test_keys_stay_claimed_while_a_failing_run_is_retried_and_are_released_at_the_last_attempt(cosmos, make_settings):
    h = Harness(cosmos, make_settings(MAX_TASK_RETRIES=1), behaviour="raise", poison_queue=FakeAzureQueue())
    [rid] = _enqueue_claimed(h)

    h.run_batch()
    assert h.record()["status"] == "pending"
    assert cosmos.container(CLAIMS).items[rid]["status"] == "in_progress"

    h.azure_queue.make_visible()
    h.run_batch()
    assert h.record()["status"] == "failed"
    assert cosmos.container(CLAIMS).items == {}


def test_tasks_without_claims_never_use_the_claim_store(cosmos, make_settings):
    h = Harness(cosmos, make_settings())
    _enqueue_claimed(h, claimed=False)

    h.run_batch()

    assert h.record()["status"] == "completed"
    assert CLAIMS not in cosmos.containers
