"""Tests for ContentProcessingWorker._exclude_executor.

The worker removes the input executor from a pipeline when the input step already ran (the content
it discovered is the task's input). A conditional edge that starts at that executor must survive:
the executor is replaced by a ``pass_through`` step with the same id and keeps its edges, so the
routing conditions still apply. Every other pipeline keeps the previous behavior: the executor and
the edges that start or end at it are removed.

Run from ``contentflow-worker`` with the library and the worker on the path:

    PYTHONPATH=<repo>/contentflow-lib:<repo>/contentflow-worker python -m pytest tests -q

The worker module imports Azure SDK packages that are not needed here; a missing one is replaced by
an empty stand-in for the duration of the module's tests.
"""

import asyncio
import copy
import sys
import types

import pytest

from contentflow.models import Content, ContentIdentifier
from contentflow.pipeline import PipelineExecutor, PipelineStatus


@pytest.fixture(scope="module")
def worker_class():
    with pytest.MonkeyPatch.context() as patch:
        try:
            import azure.storage.queue  # noqa: F401
        except ImportError:
            stand_in = types.ModuleType("azure.storage.queue")
            stand_in.QueueClient = object
            stand_in.QueueMessage = object
            patch.setitem(sys.modules, "azure.storage.queue", stand_in)

        from app.worker.processing_worker import ContentProcessingWorker

        yield ContentProcessingWorker


@pytest.fixture
def exclude(worker_class):
    """_exclude_executor called with a minimal stand-in for the worker (it only uses ``name``)."""
    worker = types.SimpleNamespace(name="test-worker")

    def call(config: dict, executor_id: str) -> dict:
        return worker_class._exclude_executor(worker, config, executor_id)

    return call


def _marker_step(step_id: str) -> dict:
    """A catalog step that marks the items it processes (data.handled_by.<step id>)."""
    return {
        "id": step_id,
        "type": "field_mapper",
        "settings": {"mappings": '{"subject": "handled_by.%s"}' % step_id},
    }


INPUT_STEP = {
    "id": "input",
    "type": "azure_blob_input_discovery",
    "settings": {"blob_storage_account": "unused", "container_name": "unused"},
}


def _definition(edges: list, extra_steps=("path_a", "path_b", "other"), **extra) -> dict:
    return {
        "name": "worker_pipeline",
        "executors": [copy.deepcopy(INPUT_STEP)] + [_marker_step(step) for step in extra_steps],
        "edges": edges,
        **extra,
    }


def _ids(definition: dict) -> list:
    return [executor["id"] for executor in definition["executors"]]


# ---------------------------------------------------------------------------
# Unchanged behavior
# ---------------------------------------------------------------------------


def test_input_executor_and_its_edges_are_removed_from_a_sequential_pipeline(exclude):
    definition = _definition(
        [
            {"from": "input", "to": "path_a"},
            {"from": "path_a", "to": "path_b"},
        ],
        extra_steps=("path_a", "path_b"),
        execution_sequence=["input", "path_a", "path_b"],
    )

    result = exclude(definition, "input")

    assert _ids(result) == ["path_a", "path_b"]
    assert result["edges"] == [{"from": "path_a", "to": "path_b"}]
    assert result["execution_sequence"] == ["path_a", "path_b"]


def test_edges_into_the_input_executor_and_parallel_edges_from_it_are_removed_as_before(exclude):
    definition = _definition(
        [
            {"from": "path_b", "to": "input"},
            {"from": "input", "to": ["path_a", "path_b"], "type": "parallel"},
            {"from": "path_a", "to": "other"},
        ],
    )

    result = exclude(definition, "input")

    assert _ids(result) == ["path_a", "path_b", "other"]
    assert result["edges"] == [{"from": "path_a", "to": "other"}]


def test_pipeline_wrapped_in_a_pipeline_key_is_handled(exclude):
    config = {"pipeline": _definition([{"from": "input", "to": "path_a"}], extra_steps=("path_a",))}

    result = exclude(config, "input")

    assert _ids(result["pipeline"]) == ["path_a"]
    assert result["pipeline"]["edges"] == []


CONDITIONAL_AFTER_INPUT = [
    {"from": "input", "to": "path_a"},
    {
        "from": "path_a",
        "to": [{"target": "path_b", "condition": "data.category == 'B'"}, {"target": "other", "condition": "default"}],
        "type": "conditional",
    },
]


def test_excluding_a_target_of_a_conditional_edge_removes_only_the_executor_as_before(exclude):
    result = exclude(_definition(copy.deepcopy(CONDITIONAL_AFTER_INPUT)), "other")

    assert _ids(result) == ["input", "path_a", "path_b"]
    assert result["edges"] == CONDITIONAL_AFTER_INPUT


def test_input_executor_before_a_classifier_step_is_removed_as_before(exclude):
    # The recommended pattern: input -> classifier step -> conditional edge
    result = exclude(_definition(copy.deepcopy(CONDITIONAL_AFTER_INPUT)), "input")

    assert _ids(result) == ["path_a", "path_b", "other"]
    assert result["edges"] == CONDITIONAL_AFTER_INPUT[1:]


# ---------------------------------------------------------------------------
# A conditional edge that starts at the input executor
# ---------------------------------------------------------------------------

CONDITIONAL_FROM_INPUT = [
    {
        "from": "input",
        "to": [
            {"target": "path_a", "condition": "data.category == 'A'"},
            {"target": "path_b", "condition": "data.category == 'B'"},
            {"target": "other", "condition": "default"},
        ],
        "type": "conditional",
    }
]


def test_input_executor_that_starts_a_conditional_edge_becomes_a_pass_through_step(exclude):
    definition = _definition(copy.deepcopy(CONDITIONAL_FROM_INPUT), execution_sequence=["input", "path_a"])
    other_steps = copy.deepcopy(definition["executors"][1:])

    result = exclude(definition, "input")

    assert _ids(result) == ["input", "path_a", "path_b", "other"]
    assert result["executors"][0] == {"id": "input", "type": "pass_through", "settings": {}}
    assert result["executors"][1:] == other_steps
    assert result["edges"] == CONDITIONAL_FROM_INPUT
    assert result["execution_sequence"] == ["input", "path_a"]


def test_every_match_edge_with_target_objects_keeps_the_input_step(exclude):
    edges = [
        {
            "from": "input",
            "to": [{"target": "path_a"}, {"target": "path_b", "condition": "data.category == 'B'"}],
            "type": "parallel",
        },
        {"from": "path_a", "to": "other"},
    ]

    result = exclude(_definition(copy.deepcopy(edges)), "input")

    assert result["executors"][0] == {"id": "input", "type": "pass_through", "settings": {}}
    assert result["edges"] == edges


def test_other_edges_of_the_replaced_input_executor_are_kept_too(exclude):
    edges = CONDITIONAL_FROM_INPUT + [{"from": "input", "to": "other"}]

    result = exclude(_definition(copy.deepcopy(edges)), "input")

    assert result["edges"] == edges


def test_conditional_edge_from_input_is_handled_in_a_pipeline_key(exclude):
    config = {"pipeline": _definition(copy.deepcopy(CONDITIONAL_FROM_INPUT))}

    result = exclude(config, "input")

    assert result["pipeline"]["executors"][0]["type"] == "pass_through"
    assert result["pipeline"]["edges"] == CONDITIONAL_FROM_INPUT


# ---------------------------------------------------------------------------
# The transformed pipeline routes in-process (as the worker runs it)
# ---------------------------------------------------------------------------


def _item(canonical_id: str, category: str) -> Content:
    return Content(
        id=ContentIdentifier(canonical_id=canonical_id, unique_id=canonical_id),
        data={"category": category, "subject": f"subject of {canonical_id}"},
    )


def _run(definition: dict, items: list):
    async def run():
        async with PipelineExecutor.from_pipeline_definition_dict(pipeline_definition=definition) as executor:
            return await executor.execute(items)

    return asyncio.run(run())


def _handled_by(item: Content) -> list:
    return sorted(item.data.get("handled_by", {}))


def test_item_that_does_not_match_the_single_target_is_not_processed(exclude):
    # With the edge removed, the only target would become the start step and process every item
    edges = [{"from": "input", "to": [{"target": "path_a", "condition": "data.category == 'A'"}], "type": "conditional"}]
    definition = exclude(_definition(edges, extra_steps=("path_a",)), "input")
    item_a, item_b = _item("i-a", "A"), _item("i-b", "B")

    result = _run(definition, [item_a, item_b])

    assert result.status == PipelineStatus.COMPLETED, result.error
    assert [c.id.canonical_id for c in result.content] == ["i-a"]
    assert _handled_by(result.content[0]) == ["path_a"]
    assert _handled_by(item_b) == []


def test_items_are_routed_to_the_first_match_or_the_default(exclude):
    definition = exclude(_definition(copy.deepcopy(CONDITIONAL_FROM_INPUT)), "input")
    items = [_item("i-a", "A"), _item("i-b", "B"), _item("i-x", "X")]

    result = _run(definition, items)

    assert result.status == PipelineStatus.COMPLETED, result.error
    assert [_handled_by(item) for item in items] == [["path_a"], ["path_b"], ["other"]]


def test_transformed_pipeline_with_a_join_fires_once_and_merges_the_routed_items(exclude):
    edges = [
        {
            "from": "input",
            "to": [{"target": "path_a", "condition": "data.category == 'A'"}, {"target": "path_b", "condition": "data.category == 'B'"}],
            "type": "conditional_parallel",
        },
        {"from": ["path_a", "path_b"], "to": "merge", "type": "join"},
    ]
    definition = _definition(edges, extra_steps=("path_a", "path_b"))
    definition["executors"].append({"id": "merge", "type": "fan_in_aggregator"})
    definition = exclude(definition, "input")

    result = _run(definition, [_item("i-a", "A"), _item("i-z", "Z")])

    assert result.status == PipelineStatus.COMPLETED, result.error
    assert [c.id.canonical_id for c in result.content] == ["i-a"]
    joins = [e for e in result.events if e.event_type == "executor_invoked" and e.executor_id == "merge"]
    assert len(joins) == 1
