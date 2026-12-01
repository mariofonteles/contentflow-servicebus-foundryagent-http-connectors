"""Tests for conditional edges: per-item routing on pipeline connections.

A conditional edge lists targets with a ``condition`` (or ``default``). The factory builds an
internal router step between the source and the targets; the router sends each target the items
routed to it, or an empty "not routed" batch so that downstream joins still receive a message
from every branch. Every executor passes a not-routed batch on without processing it.

The pipelines run in-process with catalog steps (``pass_through``, ``fan_in_aggregator``) and a
test-only step (``test_tag``) that records what it processes and marks the items it touches.
Steps use ``fail_pipeline_on_error: True`` so that an error in a step fails the run instead of
being logged and hidden behind an unchanged item.
"""

import asyncio
import copy
import logging
from typing import Any, Dict, List, Optional, Sequence, Union
from unittest.mock import AsyncMock, MagicMock

import pytest

from agent_framework import WorkflowContext, handler

from contentflow.executors import ExecutorConfig
from contentflow.executors import base as executors_base
from contentflow.executors.base import BaseExecutor
from contentflow.models import Content, ContentIdentifier
from contentflow.pipeline import PipelineExecutor, PipelineFactory, PipelineStatus
from contentflow.utils.secure_condition_evaluator import SecureConditionEvaluator


# ---------------------------------------------------------------------------
# Test-only step
# ---------------------------------------------------------------------------


class TagExecutor(BaseExecutor):
    """Records the items it processes and appends its id to ``data["visited"]`` of each item.

    Settings: ``raise_on_call`` fails when the step is called at all; ``replace`` returns new
    objects (flagged ``data["replaced"]``) instead of the objects it received.
    """

    calls: List[tuple] = []

    def __init__(self, id: str, settings: Optional[Dict[str, Any]] = None, **kwargs):
        super().__init__(id=id, settings=settings, **kwargs)
        self.raise_on_call = bool(self.get_setting("raise_on_call", default=False))
        self.replace = bool(self.get_setting("replace", default=False))

    async def process_input(
        self,
        input: Union[Content, List[Content]],
        ctx: WorkflowContext[Union[Content, List[Content]], Union[Content, List[Content]]],
    ) -> Union[Content, List[Content]]:
        items = input if isinstance(input, list) else [input]
        shape = "list" if isinstance(input, list) else "single"
        TagExecutor.calls.append((self.id, [item.id.canonical_id for item in items], shape))
        if self.raise_on_call:
            raise RuntimeError(f"{self.id} must not be called")
        for item in items:
            item.data.setdefault("visited", []).append(self.id)
        if self.replace:
            copies = [item.model_copy(deep=True) for item in items]
            for copy_ in copies:
                copy_.data["replaced"] = True
            return copies if isinstance(input, list) else copies[0]
        return input


_TAG_CONFIG = ExecutorConfig(
    id="test_tag",
    name="Test tag",
    description="Test-only step that records and marks the items it processes",
    module_path=TagExecutor.__module__,
    class_name="TagExecutor",
    category="Test",
    version="1.0.0",
)


class BarrierExecutor(TagExecutor):
    """
    Test-only step that only completes once ``BarrierExecutor.barrier`` is released, which
    happens when every party is inside a step at the same time. Branches that run one after
    the other never release it: the wait times out and the step fails the run.
    """

    barrier: Optional[asyncio.Barrier] = None
    timeout_seconds: float = 3.0

    async def process_input(self, input, ctx):
        await asyncio.wait_for(BarrierExecutor.barrier.wait(), timeout=BarrierExecutor.timeout_seconds)
        return await super().process_input(input, ctx)


_BARRIER_CONFIG = ExecutorConfig(
    id="test_barrier",
    name="Test barrier",
    description="Test-only step that waits until all parallel branches are inside a step",
    module_path=BarrierExecutor.__module__,
    class_name="BarrierExecutor",
    category="Test",
    version="1.0.0",
)


class RawStepExecutor(BaseExecutor):
    """
    Test-only step that does not recognize not-routed batches: its handler replaces the one of
    ``BaseExecutor`` and processes every list it receives, an empty one too (like a step that is
    not a ``BaseExecutor``). It records ``(id, item ids, is a not-routed batch)`` per call and
    marks the items it gets with its id.
    """

    calls: List[tuple] = []

    async def process_input(self, input, ctx):
        raise NotImplementedError

    @handler
    async def handle_content(
        self,
        input: Union[Content, List[Content]],
        ctx: WorkflowContext[Union[Content, List[Content]], Union[Content, List[Content]]],
    ) -> None:
        items = input if isinstance(input, list) else [input]
        RawStepExecutor.calls.append(
            (self.id, [item.id.canonical_id for item in items], isinstance(input, executors_base.NotRoutedBatch))
        )
        for item in items:
            item.data.setdefault("visited", []).append(self.id)
        await ctx.send_message(input)
        await ctx.yield_output(input)


_RAW_CONFIG = ExecutorConfig(
    id="test_raw",
    name="Test raw step",
    description="Test-only step that does not recognize not-routed batches and processes every list it receives",
    module_path=RawStepExecutor.__module__,
    class_name="RawStepExecutor",
    category="Test",
    version="1.0.0",
)


@pytest.fixture(autouse=True)
def _reset_calls():
    TagExecutor.calls = []
    RawStepExecutor.calls = []
    BarrierExecutor.barrier = None
    yield
    TagExecutor.calls = []
    RawStepExecutor.calls = []
    BarrierExecutor.barrier = None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

FAIL = {"fail_pipeline_on_error": True}


def _item(canonical_id: str, **data) -> Content:
    return Content(
        id=ContentIdentifier(canonical_id=canonical_id, unique_id=canonical_id),
        data=dict(data),
    )


def _tag(step_id: str, **settings) -> Dict[str, Any]:
    return {"id": step_id, "type": "test_tag", "settings": {**FAIL, **settings}}


def _pass(step_id: str) -> Dict[str, Any]:
    return {"id": step_id, "type": "pass_through", "settings": dict(FAIL)}


def _merge(step_id: str = "merge") -> Dict[str, Any]:
    return {"id": step_id, "type": "fan_in_aggregator", "settings": dict(FAIL)}


def _target(target: str, condition: Optional[str] = None, **extra) -> Dict[str, Any]:
    entry: Dict[str, Any] = {"target": target}
    if condition is not None:
        entry["condition"] = condition
    entry.update(extra)
    return entry


def _pipeline(executors: List[Dict[str, Any]], edges: List[Dict[str, Any]], name: str = "routing") -> Dict[str, Any]:
    return {"name": name, "executors": executors, "edges": edges}


def _factory(definition: Dict[str, Any], subpipelines: Sequence[Dict[str, Any]] = ()) -> PipelineFactory:
    factory = PipelineFactory.from_pipeline_definition_dict(definition)
    factory.executor_registry.register_executor(_TAG_CONFIG)
    factory.executor_registry.register_executor(_BARRIER_CONFIG)
    factory.executor_registry.register_executor(_RAW_CONFIG)
    for subpipeline in subpipelines:
        factory._pipeline_configs[subpipeline["name"]] = subpipeline
    return factory


def _executor(definition: Dict[str, Any], subpipelines: Sequence[Dict[str, Any]] = ()) -> PipelineExecutor:
    return PipelineExecutor(factory=_factory(definition, subpipelines), pipeline_name=definition["name"])


async def _run(definition: Dict[str, Any], message, subpipelines: Sequence[Dict[str, Any]] = ()):
    result = await _executor(definition, subpipelines).execute(message)
    assert result.status == PipelineStatus.COMPLETED, result.error
    return result


async def _build(definition: Dict[str, Any], subpipelines: Sequence[Dict[str, Any]] = ()):
    return await _factory(definition, subpipelines).create_pipeline(definition["name"])


def _processed(step_id: str) -> List[str]:
    """Canonical ids processed by a step, in call order."""
    return [cid for sid, ids, _shape in TagExecutor.calls if sid == step_id for cid in ids]


def _called(step_id: str) -> bool:
    return any(sid == step_id for sid, _ids, _shape in TagExecutor.calls)


def _ids(content) -> List[str]:
    items = content if isinstance(content, list) else [content]
    return [item.id.canonical_id for item in items]


def _visited(item: Content) -> List[str]:
    return sorted(item.data.get("visited", []))


def _invocations(result, step_id: str) -> int:
    return sum(1 for e in result.events if e.event_type == "executor_invoked" and e.executor_id == step_id)


def _marker():
    return executors_base.NotRoutedBatch()


# ---------------------------------------------------------------------------
# First match, with default
# ---------------------------------------------------------------------------

FIRST_MATCH_EXECUTORS = [
    _pass("classify"),
    _tag("path_a"),
    _tag("path_b"),
    _tag("other"),
]


def _first_match_edges(edge_type: Optional[str] = "conditional") -> List[Dict[str, Any]]:
    edge: Dict[str, Any] = {
        "from": "classify",
        "to": [
            _target("path_a", "data.category == 'A'"),
            _target("path_b", "data.category in ['A', 'B']"),
            _target("other", "default"),
        ],
    }
    if edge_type is not None:
        edge["type"] = edge_type
    return [edge]


@pytest.mark.parametrize("edge_type", ["conditional", None, "sequential"])
async def test_first_match_routes_each_item_to_one_target_and_unknown_to_default(edge_type):
    definition = _pipeline(FIRST_MATCH_EXECUTORS, _first_match_edges(edge_type))
    items = [_item("i-a", category="A"), _item("i-b", category="B"), _item("i-x", category="X")]

    await _run(definition, items)

    # i-a also satisfies path_b's condition: only the first matching target gets it
    assert _processed("path_a") == ["i-a"]
    assert _processed("path_b") == ["i-b"]
    assert _processed("other") == ["i-x"]
    assert [i.data["visited"] for i in items] == [["path_a"], ["path_b"], ["other"]]


async def test_batch_is_split_across_branches_and_each_branch_gets_a_list():
    definition = _pipeline(FIRST_MATCH_EXECUTORS, _first_match_edges())
    items = [_item(f"a{n}", category="A") for n in range(3)] + [_item("b0", category="B")]

    await _run(definition, items)

    assert _processed("path_a") == ["a0", "a1", "a2"]
    assert _processed("path_b") == ["b0"]
    assert not _called("other")
    assert {shape for _sid, _ids_, shape in TagExecutor.calls} == {"list"}


async def test_single_content_input_is_routed_as_a_one_item_list():
    definition = _pipeline(FIRST_MATCH_EXECUTORS, _first_match_edges())

    await _run(definition, _item("only", category="B"))

    assert TagExecutor.calls == [("path_b", ["only"], "list")]


async def test_first_match_without_default_sends_unmatched_item_nowhere():
    edges = [
        {
            "from": "classify",
            "to": [_target("path_a", "data.category == 'A'"), _target("path_b", "data.category == 'B'")],
            "type": "conditional",
        }
    ]
    definition = _pipeline(FIRST_MATCH_EXECUTORS[:3], edges)

    await _run(definition, [_item("i-a", category="A"), _item("i-z", category="Z")])

    assert _processed("path_a") == ["i-a"]
    assert not _called("path_b")


# ---------------------------------------------------------------------------
# Every match, an unconditional target and a join
# ---------------------------------------------------------------------------

EVERY_MATCH_EXECUTORS = [
    _pass("classify"),
    _tag("baseline"),
    _tag("ev_a"),
    _tag("ev_b"),
    _merge(),
]


@pytest.mark.parametrize("edge_type", ["conditional_parallel", "parallel"])
async def test_every_match_sends_each_item_to_every_matching_target_and_the_join_fires_once(edge_type):
    edges = [
        {
            "from": "classify",
            "to": [
                _target("baseline"),
                _target("ev_a", "data.category in ['A', 'AB']"),
                _target("ev_b", "data.category in ['B', 'AB']"),
            ],
            "type": edge_type,
        },
        {"from": ["baseline", "ev_a", "ev_b"], "to": "merge", "type": "join", "wait_strategy": "all"},
    ]
    items = [_item("i-a", category="A"), _item("i-b", category="B"), _item("i-ab", category="AB"), _item("i-c", category="C")]

    result = await _run(_pipeline(EVERY_MATCH_EXECUTORS, edges), items)

    assert _processed("baseline") == ["i-a", "i-b", "i-ab", "i-c"]
    assert sorted(_processed("ev_a")) == ["i-a", "i-ab"]
    assert sorted(_processed("ev_b")) == ["i-ab", "i-b"]
    assert _invocations(result, "merge") == 1
    # every item once, with the marks of every branch it went through
    assert sorted(_ids(result.content)) == ["i-a", "i-ab", "i-b", "i-c"]
    visited = {item.id.canonical_id: _visited(item) for item in result.content}
    assert visited == {
        "i-a": ["baseline", "ev_a"],
        "i-b": ["baseline", "ev_b"],
        "i-ab": ["baseline", "ev_a", "ev_b"],
        "i-c": ["baseline"],
    }


async def test_every_match_default_receives_items_that_matched_no_conditional_target():
    edges = [
        {
            "from": "classify",
            "to": [
                _target("baseline"),
                _target("ev_a", "data.category == 'A'"),
                _target("ev_b", "default"),
            ],
            "type": "conditional_parallel",
        },
        {"from": ["baseline", "ev_a", "ev_b"], "to": "merge", "type": "join"},
    ]
    executors = [_pass("classify"), _tag("baseline"), _tag("ev_a"), _tag("ev_b"), _merge()]

    result = await _run(_pipeline(executors, edges), [_item("i-a", category="A"), _item("i-c", category="C")])

    # the unconditional target does not count as a match for the default
    assert _processed("baseline") == ["i-a", "i-c"]
    assert _processed("ev_a") == ["i-a"]
    assert _processed("ev_b") == ["i-c"]
    assert _invocations(result, "merge") == 1


# ---------------------------------------------------------------------------
# A branch of two steps and a join
# ---------------------------------------------------------------------------

TWO_STEP_EXECUTORS = [
    _pass("classify"),
    _tag("a1"),
    _tag("a2"),
    _tag("b1"),
    _tag("b2"),
    _merge(),
]
TWO_STEP_EDGES = [
    {
        "from": "classify",
        "to": [_target("a1", "data.category == 'A'"), _target("b1", "data.category == 'B'")],
        "type": "conditional_parallel",
    },
    {"from": "a1", "to": "a2"},
    {"from": "b1", "to": "b2"},
    {"from": ["a2", "b2"], "to": "merge", "type": "join"},
]


async def test_two_step_branch_never_touches_non_matching_items_and_the_join_fires():
    items = [_item("i-a", category="A"), _item("i-b", category="B")]

    result = await _run(_pipeline(TWO_STEP_EXECUTORS, TWO_STEP_EDGES), items)

    assert _processed("a1") == ["i-a"]
    assert _processed("a2") == ["i-a"]
    assert _processed("b1") == ["i-b"]
    assert _processed("b2") == ["i-b"]
    assert items[0].data["visited"] == ["a1", "a2"]
    assert items[1].data["visited"] == ["b1", "b2"]
    assert _invocations(result, "merge") == 1
    assert sorted(_ids(result.content)) == ["i-a", "i-b"]


async def test_branch_steps_are_not_called_when_nothing_is_routed_to_them():
    executors = [
        _pass("classify"),
        _tag("a1"),
        _tag("a2"),
        _tag("b1", raise_on_call=True),
        _tag("b2", raise_on_call=True),
        _merge(),
    ]

    result = await _run(_pipeline(executors, TWO_STEP_EDGES), [_item("i-a", category="A")])

    # b1 and b2 raise (and fail the run) if they are called, even with an empty batch
    assert not _called("b1") and not _called("b2")
    assert _invocations(result, "merge") == 1
    assert _ids(result.content) == ["i-a"]


# ---------------------------------------------------------------------------
# No match and no default
# ---------------------------------------------------------------------------


async def test_item_with_no_match_and_no_default_is_dropped_and_the_join_still_fires():
    result = await _run(_pipeline(TWO_STEP_EXECUTORS, TWO_STEP_EDGES), [_item("i-z", category="Z")])

    assert TagExecutor.calls == []
    assert _invocations(result, "merge") == 1


async def test_dropped_item_is_not_in_the_result_of_a_mixed_batch():
    result = await _run(
        _pipeline(TWO_STEP_EXECUTORS, TWO_STEP_EDGES),
        [_item("i-a", category="A"), _item("i-z", category="Z")],
    )

    assert _ids(result.content) == ["i-a"]
    assert _processed("a1") == ["i-a"]
    assert not _called("b1")


async def test_step_after_the_join_is_not_called_when_nothing_was_routed_to_any_branch():
    executors = TWO_STEP_EXECUTORS + [_tag("after", raise_on_call=True)]
    edges = TWO_STEP_EDGES + [{"from": "merge", "to": "after"}]

    result = await _run(_pipeline(executors, edges), [_item("i-z", category="Z")])

    # the join forwards a not-routed batch, which the next step passes on without processing
    assert TagExecutor.calls == []
    assert _invocations(result, "merge") == 1
    assert _invocations(result, "after") == 1


# ---------------------------------------------------------------------------
# Build-time validation
# ---------------------------------------------------------------------------

BASE_EXECUTORS = [_pass("classify"), _tag("path_a"), _tag("path_b")]


def _edge_to(*targets, edge_type: Optional[str] = "conditional", source: Any = "classify") -> List[Dict[str, Any]]:
    edge: Dict[str, Any] = {"from": source, "to": list(targets)}
    if edge_type is not None:
        edge["type"] = edge_type
    return [edge]


VALIDATION_CASES = {
    "missing_target": (
        _edge_to({"condition": "data.category == 'A'"}, _target("path_b", "data.category == 'B'")),
        ["classify", "target"],
    ),
    "bad_condition": (
        _edge_to(_target("path_a", "this is not a condition"), _target("path_b", "default")),
        ["classify", "path_a", "condition"],
    ),
    "two_defaults": (
        _edge_to(_target("path_a", "default"), _target("path_b", "default")),
        ["classify", "default"],
    ),
    "conditional_target_without_condition": (
        _edge_to(_target("path_a", "data.category == 'A'"), _target("path_b")),
        ["classify", "path_b", "condition"],
    ),
    "unknown_key": (
        _edge_to(_target("path_a", "data.category == 'A'", weight=2), _target("path_b", "default")),
        ["classify", "path_a", "weight"],
    ),
    "duplicate_target": (
        _edge_to(_target("path_a", "data.category == 'A'"), _target("path_a", "data.category == 'B'")),
        ["classify", "path_a"],
    ),
    "plain_string_target_in_conditional_mode": (
        _edge_to("path_a", _target("path_b", "default")),
        ["classify", "path_a", "condition"],
    ),
    "source_is_a_list": (
        _edge_to(_target("path_a", "data.category == 'A'"), _target("path_b", "default"), source=["classify", "path_b"]),
        ["Conditional edge", "single"],
    ),
    "condition_on_a_join_edge": (
        [{"from": ["path_a", "path_b"], "to": _target("classify", "data.category == 'A'"), "type": "join"}],
        ["Join edge", "conditions"],
    ),
    "second_conditional_edge_from_the_same_source": (
        _edge_to(_target("path_a", "data.category == 'A'"), _target("path_b", "default"))
        + _edge_to(_target("path_b", "data.category == 'B'"), _target("path_a", "default")),
        ["classify", "more than one"],
    ),
}


@pytest.mark.parametrize("case", list(VALIDATION_CASES))
async def test_invalid_conditional_edge_raises_value_error_naming_the_edge_and_the_target(case):
    edges, expected = VALIDATION_CASES[case]

    with pytest.raises(ValueError) as error:
        await _build(_pipeline(BASE_EXECUTORS, edges))

    for fragment in expected:
        assert fragment in str(error.value), f"{fragment!r} not in {error.value}"


async def test_user_executor_ids_cannot_use_the_router_prefix():
    definition = _pipeline([_pass("__route__classify"), _tag("path_a")], [{"from": "__route__classify", "to": "path_a"}])

    with pytest.raises(ValueError, match="__route__"):
        await _build(definition)


async def test_target_not_in_the_pipeline_is_skipped_with_a_warning(caplog):
    executors = [
        _pass("classify"),
        _tag("path_a"),
        {"id": "path_off", "type": "test_tag", "settings": {**FAIL, "enabled": False}},
    ]
    edges = _edge_to(_target("path_a", "data.category == 'A'"), _target("path_off", "default"))

    with caplog.at_level(logging.WARNING, logger="contentflow.lib.pipeline.factory"):
        await _run(_pipeline(executors, edges), [_item("i-a", category="A"), _item("i-z", category="Z")])

    assert _processed("path_a") == ["i-a"]
    assert any("path_off" in record.getMessage() for record in caplog.records if record.levelno == logging.WARNING)


async def test_conditions_are_parsed_when_the_pipeline_is_built_not_per_item():
    # A broken condition fails at build time even though no item ever reaches the edge
    edges = _edge_to(_target("path_a", "data.category"), _target("path_b", "default"))

    with pytest.raises(ValueError):
        await _build(_pipeline(BASE_EXECUTORS, edges))


# ---------------------------------------------------------------------------
# The internal router is not visible to consumers
# ---------------------------------------------------------------------------


def _router_ids(events) -> set:
    return {
        getattr(e, "executor_id", None)
        for e in events
        if str(getattr(e, "executor_id", None) or "").startswith("__route__")
    }


async def test_router_runs_in_the_workflow_but_is_not_reported_by_execute():
    definition = _pipeline(EVERY_MATCH_EXECUTORS, _every_match_edges())
    item = _item("i-a", category="A")

    # The workflow itself does run a router step ...
    workflow = await _build(definition)
    raw_events = await workflow.run(_item("i-raw", category="A"))
    assert _router_ids(raw_events), "expected the workflow to run an internal router step"

    # ... and PipelineExecutor never reports it
    result = await _executor(definition).execute(item)
    assert result.status == PipelineStatus.COMPLETED, result.error
    assert result.events
    assert not [e for e in result.events if (e.executor_id or "").startswith("__route__")]


async def test_router_is_not_reported_by_execute_stream():
    definition = _pipeline(EVERY_MATCH_EXECUTORS, _every_match_edges())

    streamed = [event async for event in _executor(definition).execute_stream(_item("i-a", category="A"))]

    assert streamed
    assert not [e for e in streamed if (e.executor_id or "").startswith("__route__")]
    assert any(e.executor_id == "merge" and e.event_type == "executor_completed" for e in streamed)


def _every_match_edges() -> List[Dict[str, Any]]:
    return [
        {
            "from": "classify",
            "to": [_target("baseline"), _target("ev_a", "data.category == 'A'"), _target("ev_b", "data.category == 'B'")],
            "type": "conditional_parallel",
        },
        {"from": ["baseline", "ev_a", "ev_b"], "to": "merge", "type": "join"},
    ]


async def test_result_content_is_the_last_output_that_carries_items():
    # No join: path_a replaces the items; path_b gets nothing and its empty output comes last
    executors = [_pass("classify"), _tag("path_a", replace=True), _tag("path_b")]
    edges = _edge_to(_target("path_a", "data.category == 'A'"), _target("path_b", "data.category == 'B'"))
    items = [_item("i-1", category="A"), _item("i-2", category="A")]

    result = await _run(_pipeline(executors, edges), items)

    outputs = [e for e in result.events if e.event_type == "output"]
    assert isinstance(outputs[-1].data, list) and not outputs[-1].data, "the last output event should be empty"
    assert _ids(result.content) == ["i-1", "i-2"]
    assert all(item.data.get("replaced") for item in result.content)


async def test_result_is_not_replaced_by_not_routed_outputs_when_every_item_is_dropped():
    edges = _edge_to(_target("path_a", "data.category == 'A'"), _target("path_b", "data.category == 'B'"))
    item = _item("i-z", category="Z")

    result = await _run(_pipeline(BASE_EXECUTORS, edges), item)

    # the outputs after the classifier are all empty: the classifier's output stays the result
    assert result.content is item
    assert TagExecutor.calls == []


# ---------------------------------------------------------------------------
# Existing behavior is unchanged
# ---------------------------------------------------------------------------


async def test_ordinary_empty_list_is_still_processed_by_the_first_step():
    # The API starts a test run with [] and input executors do real work on it
    definition = _pipeline([_tag("t1"), _tag("t2")], [{"from": "t1", "to": "t2"}])

    result = await _run(definition, [])

    assert TagExecutor.calls == [("t1", [], "list"), ("t2", [], "list")]
    assert result.content == []


async def test_sequential_parallel_and_join_edges_behave_as_before():
    executors = [_tag("start"), _tag("left"), _tag("right"), _merge()]
    edges = [
        {"from": "start", "to": ["left", "right"], "type": "parallel"},
        {"from": ["left", "right"], "to": "merge", "type": "join"},
    ]
    items = [_item("i-1"), _item("i-2")]

    result = await _run(_pipeline(executors, edges), items)

    assert _processed("left") == ["i-1", "i-2"] and _processed("right") == ["i-1", "i-2"]
    assert _invocations(result, "merge") == 1
    assert sorted(_ids(result.content)) == ["i-1", "i-2"]
    assert not _router_ids(await (await _build(_pipeline(executors, edges))).run(_item("i-3")))


async def test_execution_sequence_pipeline_is_unchanged():
    definition = {
        "name": "sequence",
        "executors": [_tag("s1"), _tag("s2")],
        "execution_sequence": ["s1", "s2"],
    }

    result = await _run(definition, [_item("i-1")])

    assert _processed("s1") == ["i-1"] and _processed("s2") == ["i-1"]
    assert result.content[0].data["visited"] == ["s1", "s2"]


async def test_per_step_condition_still_passes_non_matching_items_through_untouched():
    executors = [_pass("start"), _tag("only_a", condition="data.category == 'A'")]
    items = [_item("i-a", category="A"), _item("i-b", category="B")]

    result = await _run(_pipeline(executors, [{"from": "start", "to": "only_a"}]), items)

    assert _processed("only_a") == ["i-a"]
    assert sorted(_ids(result.content)) == ["i-a", "i-b"]
    assert "visited" not in items[1].data


async def test_per_step_condition_can_be_combined_with_a_conditional_edge():
    executors = [_pass("classify"), _tag("path_a", condition="data.priority == 'high'"), _tag("path_b")]
    edges = _edge_to(_target("path_a", "data.category == 'A'"), _target("path_b", "default"))
    items = [_item("hi", category="A", priority="high"), _item("lo", category="A", priority="low")]

    await _run(_pipeline(executors, edges), items)

    # both are routed to path_a; its own condition decides which one it processes
    assert _processed("path_a") == ["hi"]
    assert "visited" not in items[1].data


# ---------------------------------------------------------------------------
# Sample 44 runs offline with catalog executors
# ---------------------------------------------------------------------------


def _load_sample_44():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parent.parent / "samples" / "44-conditional-routing" / "conditional_example.py"
    spec = importlib.util.spec_from_file_location("sample_44_conditional_example", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def _routed_by_sample(pipeline_name: str) -> Dict[str, List[str]]:
    sample = _load_sample_44()
    result = await sample.route_tickets(pipeline_name, sample.create_tickets())
    assert result.status == PipelineStatus.COMPLETED, result.error
    assert _invocations(result, "collect") == 1
    assert not [e for e in result.events if (e.executor_id or "").startswith("__route__")]
    return {ticket.id.canonical_id: sample.handled_by(ticket) for ticket in result.content}


async def test_sample_44_first_match_routes_each_ticket_to_one_queue():
    assert await _routed_by_sample("first_match_routing") == {
        "T-100": ["billing_queue"],
        "T-101": ["billing_queue"],
        "T-102": ["tech_urgent_queue"],
        "T-103": ["tech_queue"],
        "T-104": ["general_queue"],
        "T-105": ["general_queue"],
    }


async def test_sample_44_every_match_routes_each_ticket_to_every_matching_branch():
    assert await _routed_by_sample("every_match_routing") == {
        "T-100": ["audit_log", "billing_review", "escalate", "notify_billing"],
        "T-101": ["audit_log", "billing_review", "notify_billing"],
        "T-102": ["audit_log", "escalate"],
        "T-103": ["audit_log", "triage"],
        "T-104": ["audit_log", "triage"],
        "T-105": ["audit_log", "escalate"],
    }


# ---------------------------------------------------------------------------
# Nested routing and conditions on branch steps
# ---------------------------------------------------------------------------


async def test_conditional_edge_inside_a_routed_branch():
    executors = [
        _pass("classify"),
        _tag("grp_a"),
        _tag("grp_b"),
        _tag("a_high"),
        _tag("a_low"),
        _merge(),
    ]
    edges = [
        {
            "from": "classify",
            "to": [_target("grp_a", "data.category == 'A'"), _target("grp_b", "data.category == 'B'")],
            "type": "conditional_parallel",
        },
        {
            "from": "grp_a",
            "to": [_target("a_high", "data.priority == 'high'"), _target("a_low", "default")],
            "type": "conditional",
        },
        {"from": ["a_high", "a_low", "grp_b"], "to": "merge", "type": "join"},
    ]
    items = [
        _item("a-hi", category="A", priority="high"),
        _item("a-lo", category="A", priority="low"),
        _item("b-1", category="B", priority="high"),
    ]

    result = await _run(_pipeline(executors, edges), items)

    assert _processed("grp_a") == ["a-hi", "a-lo"]
    assert _processed("a_high") == ["a-hi"]
    assert _processed("a_low") == ["a-lo"]
    assert _processed("grp_b") == ["b-1"]
    assert _invocations(result, "merge") == 1
    assert sorted(_ids(result.content)) == ["a-hi", "a-lo", "b-1"]


async def test_nested_routing_with_nothing_routed_to_the_outer_branch_still_joins():
    executors = [_pass("classify"), _tag("grp_a"), _tag("grp_b"), _tag("a_high", raise_on_call=True), _tag("a_low", raise_on_call=True), _merge()]
    edges = [
        {
            "from": "classify",
            "to": [_target("grp_a", "data.category == 'A'"), _target("grp_b", "data.category == 'B'")],
            "type": "conditional_parallel",
        },
        {
            "from": "grp_a",
            "to": [_target("a_high", "data.priority == 'high'"), _target("a_low", "default")],
            "type": "conditional",
        },
        {"from": ["a_high", "a_low", "grp_b"], "to": "merge", "type": "join"},
    ]

    result = await _run(_pipeline(executors, edges), [_item("b-1", category="B")])

    assert not _called("a_high") and not _called("a_low") and not _called("grp_a")
    assert _invocations(result, "merge") == 1
    assert _ids(result.content) == ["b-1"]


async def test_not_routed_batch_skips_a_step_with_a_condition_and_the_join_still_fires():
    executors = [
        _pass("classify"),
        _tag("a1"),
        _tag("b1", condition="data.category == 'B'", raise_on_call=True),
        _merge(),
    ]
    edges = [
        {
            "from": "classify",
            "to": [_target("a1", "data.category == 'A'"), _target("b1", "data.category == 'B'")],
            "type": "conditional_parallel",
        },
        {"from": ["a1", "b1"], "to": "merge", "type": "join"},
    ]

    result = await _run(_pipeline(executors, edges), [_item("i-a", category="A")])

    # without the marker check, b1 would receive an empty batch and run its condition and process_input
    assert not _called("b1")
    assert _invocations(result, "merge") == 1
    assert _ids(result.content) == ["i-a"]


async def test_run_started_with_an_empty_list_routes_nothing_and_completes():
    # An API-style run starts the first step with [] and nothing can be routed
    edges = _edge_to(_target("path_a", "data.category == 'A'"), _target("path_b", "default"))

    result = await _run(_pipeline([_pass("classify"), _tag("path_a", raise_on_call=True), _tag("path_b", raise_on_call=True)], edges), [])

    assert TagExecutor.calls == []
    assert result.status == PipelineStatus.COMPLETED


# ---------------------------------------------------------------------------
# Run-time errors of conditions are not swallowed and carry no item data
# ---------------------------------------------------------------------------


async def test_condition_that_cannot_be_evaluated_fails_the_run_without_item_data():
    edges = _edge_to(_target("path_a", "data.score > 5"), _target("path_b", "default"))
    # score is missing: None > 5 cannot be evaluated
    item = _item("i-1", note="leak-check-value")

    result = await _executor(_pipeline(BASE_EXECUTORS, edges)).execute(item)

    assert result.status == PipelineStatus.FAILED
    assert "path_a" in result.error and "classify" in result.error
    assert "leak-check-value" not in result.error
    assert TagExecutor.calls == []


async def test_router_error_is_sanitized_and_carries_no_original_exception():
    from contentflow.pipeline._routing import ConditionalRouter, RouteTarget

    evaluator = SecureConditionEvaluator()
    router = ConditionalRouter(
        source_id="classify",
        targets=[RouteTarget("path_a", evaluator.parse_condition_string("data.score > 5"), False)],
        first_match=True,
    )
    ctx = _mock_ctx()
    batch = [_item("i-1", note="leak-check")]

    with pytest.raises(Exception) as error:
        await router._find_handler(batch)(batch, ctx)

    assert error.value.__context__ is None and error.value.__cause__ is None
    assert "leak-check" not in str(error.value)
    assert "path_a" in str(error.value)


# ---------------------------------------------------------------------------
# Router unit tests
# ---------------------------------------------------------------------------


def _mock_ctx() -> MagicMock:
    ctx = MagicMock()
    ctx.send_message = AsyncMock()
    ctx.yield_output = AsyncMock()
    return ctx


def _router(first_match: bool = True):
    from contentflow.pipeline._routing import ConditionalRouter, RouteTarget

    evaluator = SecureConditionEvaluator()
    parse = evaluator.parse_condition_string
    return ConditionalRouter(
        source_id="classify",
        targets=[
            RouteTarget("path_a", parse("data.category == 'A'"), False),
            RouteTarget("path_b", None if not first_match else parse("data.category == 'B'"), False),
            RouteTarget("other", None, True),
        ],
        first_match=first_match,
    )


def _sent_by_target(ctx: MagicMock) -> Dict[str, Any]:
    return {call.kwargs["target_id"]: call.args[0] for call in ctx.send_message.await_args_list}


async def test_router_sends_every_target_the_routed_items_or_a_not_routed_batch():
    router = _router()
    ctx = _mock_ctx()
    batch = [_item("i-a", category="A"), _item("i-x", category="X")]

    await router._find_handler(batch)(batch, ctx)

    sent = _sent_by_target(ctx)
    assert set(sent) == {"path_a", "path_b", "other"}
    assert [i.id.canonical_id for i in sent["path_a"]] == ["i-a"]
    assert [i.id.canonical_id for i in sent["other"]] == ["i-x"]
    assert isinstance(sent["path_b"], executors_base.NotRoutedBatch) and len(sent["path_b"]) == 0
    ctx.yield_output.assert_not_awaited()


async def test_router_forwards_a_not_routed_batch_as_a_not_routed_batch_to_every_target():
    router = _router()
    ctx = _mock_ctx()
    marker = _marker()

    await router._find_handler(marker)(marker, ctx)

    sent = _sent_by_target(ctx)
    assert set(sent) == {"path_a", "path_b", "other"}
    assert all(isinstance(batch, executors_base.NotRoutedBatch) for batch in sent.values())


async def test_router_treats_an_ordinary_empty_list_as_nothing_to_route():
    router = _router()
    ctx = _mock_ctx()

    await router._find_handler([])([], ctx)

    assert all(isinstance(batch, executors_base.NotRoutedBatch) for batch in _sent_by_target(ctx).values())


async def test_router_without_default_drops_unmatched_items_and_logs_only_the_item_id(caplog):
    from contentflow.pipeline._routing import ConditionalRouter, RouteTarget

    router = ConditionalRouter(
        source_id="classify",
        targets=[RouteTarget("path_a", SecureConditionEvaluator().parse_condition_string("data.category == 'A'"), False)],
        first_match=True,
    )
    ctx = _mock_ctx()
    item = _item("i-z", category="Z", secret="leak-check-data")

    with caplog.at_level(logging.DEBUG):
        await router._find_handler([item])([item], ctx)

    sent = _sent_by_target(ctx)
    assert isinstance(sent["path_a"], executors_base.NotRoutedBatch)
    messages = " ".join(r.getMessage() for r in caplog.records)
    assert "i-z" in messages
    assert "leak-check-data" not in messages


def test_router_id_cannot_collide_with_user_ids():
    from contentflow.pipeline._routing import ROUTER_ID_PREFIX, is_router_id, router_id_for

    assert router_id_for("classify") == f"{ROUTER_ID_PREFIX}classify"
    assert is_router_id(router_id_for("classify"))
    assert not is_router_id("classify") and not is_router_id(None)


# ---------------------------------------------------------------------------
# Not-routed batch (marker) in BaseExecutor
# ---------------------------------------------------------------------------


def test_not_routed_batch_is_an_empty_list_that_survives_deepcopy():
    marker = _marker()

    clone = copy.deepcopy(marker)

    assert isinstance(marker, list) and not marker
    assert isinstance(clone, executors_base.NotRoutedBatch)
    assert not isinstance(copy.deepcopy([]), executors_base.NotRoutedBatch)


@pytest.mark.parametrize(
    "settings",
    [
        {},
        {"enabled": False},
        {"condition": "data.category == 'A'"},
        {"enabled": False, "condition": "data.category == 'A'"},
    ],
)
async def test_executor_passes_a_not_routed_batch_on_without_processing_it(settings):
    executor = TagExecutor(id="step", settings={**FAIL, **settings, "raise_on_call": True})
    ctx = _mock_ctx()
    marker = _marker()

    await executor._find_handler(marker)(marker, ctx)

    ctx.send_message.assert_awaited_once()
    ctx.yield_output.assert_awaited_once()
    assert ctx.send_message.await_args.args[0] is marker
    assert ctx.yield_output.await_args.args[0] is marker
    assert TagExecutor.calls == []


async def test_executor_still_processes_an_ordinary_empty_list():
    executor = TagExecutor(id="step", settings=dict(FAIL))
    ctx = _mock_ctx()

    await executor._find_handler([])([], ctx)

    assert TagExecutor.calls == [("step", [], "list")]
    assert not isinstance(ctx.send_message.await_args.args[0], executors_base.NotRoutedBatch)


# ---------------------------------------------------------------------------
# Branches run in parallel
# ---------------------------------------------------------------------------
#
# Each branch head waits on a shared barrier that is only released when all of them are
# inside the step at the same time, so the tests fail (the wait times out) when the engine
# delivers to the branches one after the other. They do not depend on wall-clock time.

BRANCH_CATEGORIES = ["A", "B", "C"]
BRANCH_HEADS = ["head_a", "head_b", "head_c"]


def _barrier(step_id: str) -> Dict[str, Any]:
    return {"id": step_id, "type": "test_barrier", "settings": dict(FAIL)}


def _parallel_branches_pipeline(edge: Dict[str, Any]) -> Dict[str, Any]:
    executors = [_pass("classify")] + [_barrier(head) for head in BRANCH_HEADS] + [_merge()]
    edges = [edge, {"from": BRANCH_HEADS, "to": "merge", "type": "join"}]
    return _pipeline(executors, edges)


def _conditional_branches(edge_type: str) -> Dict[str, Any]:
    return {
        "from": "classify",
        "to": [_target(head, f"data.category == '{category}'") for head, category in zip(BRANCH_HEADS, BRANCH_CATEGORIES)],
        "type": edge_type,
    }


async def _run_with_barrier(definition: Dict[str, Any], items: List[Content]):
    BarrierExecutor.barrier = asyncio.Barrier(len(BRANCH_HEADS))
    result = await _executor(definition).execute(items)
    assert result.status == PipelineStatus.COMPLETED, f"branches did not run at the same time: {result.error}"
    return result


def _one_item_per_branch() -> List[Content]:
    return [_item(f"i-{category}", category=category) for category in BRANCH_CATEGORIES]


async def test_parallel_edge_branches_run_at_the_same_time():
    # Control: proves the barrier is released when the branches really run together
    edge = {"from": "classify", "to": BRANCH_HEADS, "type": "parallel"}

    result = await _run_with_barrier(_parallel_branches_pipeline(edge), _one_item_per_branch())

    assert _invocations(result, "merge") == 1


@pytest.mark.parametrize("edge_type", ["conditional_parallel", "conditional"])
async def test_conditional_branches_run_at_the_same_time(edge_type):
    items = _one_item_per_branch()

    result = await _run_with_barrier(_parallel_branches_pipeline(_conditional_branches(edge_type)), items)

    # every item reached its own branch exactly once (a targeted message is not delivered twice)
    assert _processed("head_a") == ["i-A"]
    assert _processed("head_b") == ["i-B"]
    assert _processed("head_c") == ["i-C"]
    assert _invocations(result, "merge") == 1
    assert sorted(_ids(result.content)) == ["i-A", "i-B", "i-C"]


async def test_router_is_wired_with_one_single_edge_per_target():
    workflow = await _build(_parallel_branches_pipeline(_conditional_branches("conditional")))

    router_groups = [
        group for group in workflow.edge_groups
        if any(edge.source_id.startswith("__route__") for edge in group.edges)
    ]

    assert sorted(type(group).__name__ for group in router_groups) == ["SingleEdgeGroup"] * len(BRANCH_HEADS)
    assert sorted(edge.target_id for group in router_groups for edge in group.edges) == sorted(BRANCH_HEADS)


@pytest.mark.parametrize("edge_type", ["conditional_parallel", "conditional"])
@pytest.mark.parametrize("target_count", [1, 2, 3])
async def test_building_conditional_edges_logs_no_warning(caplog, edge_type, target_count):
    heads = BRANCH_HEADS[:target_count]
    executors = [_pass("classify")] + [_tag(head) for head in heads]
    edge = {
        "from": "classify",
        "to": [_target(head, f"data.category == '{category}'") for head, category in zip(heads, BRANCH_CATEGORIES)],
        "type": edge_type,
    }

    with caplog.at_level(logging.WARNING):
        await _build(_pipeline(executors, [edge]))

    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING] == []


# ---------------------------------------------------------------------------
# Regular expressions in conditions are checked when the pipeline is built
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "condition",
    [
        "data.name regex_match '['",
        "data.name regex_match '(unclosed'",
        "data.category == 'A' or data.name regex_match '*bad'",
        "data.category == 'A' and data.name regex_match '[z-a]'",
        "data.name regex_match 5",
    ],
)
async def test_invalid_regex_in_a_condition_fails_when_the_pipeline_is_built(condition):
    edges = _edge_to(_target("path_a", condition), _target("path_b", "default"))

    with pytest.raises(ValueError) as error:
        await _build(_pipeline(BASE_EXECUTORS, edges))

    for fragment in ("classify", "path_a", "regular expression"):
        assert fragment in str(error.value), f"{fragment!r} not in {error.value}"


async def test_invalid_regex_is_reported_for_every_match_edges_too():
    edges = _edge_to(_target("path_a"), _target("path_b", "data.name regex_match '['"), edge_type="conditional_parallel")

    with pytest.raises(ValueError, match="path_b"):
        await _build(_pipeline(BASE_EXECUTORS, edges))


async def test_valid_regex_in_a_condition_routes_items():
    edges = _edge_to(
        _target("path_a", "data.name regex_match '^inv-[0-9]+$' or data.name regex_match 'receipt'"),
        _target("path_b", "default"),
    )
    items = [_item("i-1", name="inv-42"), _item("i-2", name="a receipt"), _item("i-3", name="other")]

    await _run(_pipeline(BASE_EXECUTORS, edges), items)

    assert _processed("path_a") == ["i-1", "i-2"]
    assert _processed("path_b") == ["i-3"]


# ---------------------------------------------------------------------------
# Sub-pipelines pass a not-routed batch on without running their inner pipeline
# ---------------------------------------------------------------------------
#
# A ``subpipeline`` step is not a BaseExecutor. Two inner pipelines are used: one that starts
# with a catalog step (which would pass the batch on by itself) and one that starts with a
# step that does not recognize not-routed batches and would process the empty batch.

INNER_TAGS = {
    "name": "inner_tags",
    "executors": [_tag("inner_t1"), _tag("inner_t2")],
    "execution_sequence": ["inner_t1", "inner_t2"],
}
INNER_RAW = {
    "name": "inner_raw",
    "executors": [{"id": "inner_r1", "type": "test_raw", "settings": {}}],
    "execution_sequence": ["inner_r1"],
}
INNER_PIPELINES = {"tags": INNER_TAGS, "raw": INNER_RAW}
INNER_KINDS = list(INNER_PIPELINES)


def _sub(step_id: str, pipeline: str, **settings) -> Dict[str, Any]:
    return {"id": step_id, "type": "subpipeline", "settings": {"pipeline": pipeline, **settings}}


def _inner_calls() -> List[tuple]:
    """Calls of the steps of the inner pipelines: ``(id, item ids)``, in no particular order."""
    tagged = [(sid, ids) for sid, ids, _shape in TagExecutor.calls if sid.startswith("inner_")]
    raw = [(sid, ids) for sid, ids, _marker in RawStepExecutor.calls]
    return tagged + raw


def _sub_branch_pipeline(kind: str, edge_type: str = "conditional_parallel", sub_step: Optional[Dict[str, Any]] = None):
    """classify -> [sub (category A) | b_step (category B)] -> merge -> after"""
    sub_step = sub_step or _sub("sub_a", INNER_PIPELINES[kind]["name"])
    executors = [_pass("classify"), sub_step, _tag("b_step"), _merge(), _tag("after")]
    edges = [
        {
            "from": "classify",
            "to": [_target(sub_step["id"], "data.category == 'A'"), _target("b_step", "data.category == 'B'")],
            "type": edge_type,
        },
        {"from": [sub_step["id"], "b_step"], "to": "merge", "type": "join"},
        {"from": "merge", "to": "after"},
    ]
    return _pipeline(executors, edges), [INNER_PIPELINES[kind]]


@pytest.mark.parametrize("kind", INNER_KINDS)
@pytest.mark.parametrize("edge_type", ["conditional", "conditional_parallel"])
async def test_sub_pipeline_is_not_run_when_nothing_is_routed_to_it_and_the_join_fires_once(kind, edge_type):
    definition, subpipelines = _sub_branch_pipeline(kind, edge_type)

    result = await _run(definition, [_item("i-b", category="B")], subpipelines)

    assert _inner_calls() == []
    assert _processed("b_step") == ["i-b"]
    assert _invocations(result, "merge") == 1
    assert _ids(result.content) == ["i-b"]


@pytest.mark.parametrize("kind", INNER_KINDS)
async def test_sub_pipeline_passes_the_not_routed_batch_on_so_steps_after_the_join_are_not_called(kind):
    definition, subpipelines = _sub_branch_pipeline(kind)

    result = await _run(definition, [_item("i-z", category="Z")], subpipelines)

    # nothing is routed to either branch: the sub-pipeline step and the join forward the marker
    assert _inner_calls() == []
    assert TagExecutor.calls == []
    assert _invocations(result, "merge") == 1
    assert _invocations(result, "after") == 1


@pytest.mark.parametrize("kind", INNER_KINDS)
@pytest.mark.parametrize("edge_type", ["conditional", "conditional_parallel"])
async def test_sub_pipeline_runs_as_before_when_items_are_routed_to_it(kind, edge_type):
    definition, subpipelines = _sub_branch_pipeline(kind, edge_type)
    items = [_item("i-a", category="A"), _item("i-b", category="B")]

    result = await _run(definition, items, subpipelines)

    inner_ids = ["inner_t1", "inner_t2"] if kind == "tags" else ["inner_r1"]
    assert sorted(set(sid for sid, _ids_ in _inner_calls())) == sorted(inner_ids)
    assert all(ids == ["i-a"] for _sid, ids in _inner_calls())
    assert _processed("b_step") == ["i-b"]
    assert _invocations(result, "merge") == 1
    assert sorted(_ids(result.content)) == ["i-a", "i-b"]
    assert items[0].data["visited"] == inner_ids + ["after"]
    assert items[1].data["visited"] == ["b_step", "after"]


@pytest.mark.parametrize("kind", INNER_KINDS)
async def test_sub_pipeline_runs_and_the_other_branch_is_skipped_when_only_the_sub_pipeline_is_routed(kind):
    definition, subpipelines = _sub_branch_pipeline(kind)

    result = await _run(definition, [_item("i-a", category="A")], subpipelines)

    assert _inner_calls() and all(ids == ["i-a"] for _sid, ids in _inner_calls())
    assert not _called("b_step")
    assert _invocations(result, "merge") == 1
    assert _ids(result.content) == ["i-a"]


@pytest.mark.parametrize("kind", INNER_KINDS)
async def test_sub_pipeline_that_is_the_second_step_of_a_branch_passes_the_not_routed_batch_on(kind):
    executors = [
        _pass("classify"),
        _tag("a1"),
        _sub("sub_a2", INNER_PIPELINES[kind]["name"]),
        _tag("b1"),
        _tag("b2"),
        _merge(),
    ]
    edges = [
        {
            "from": "classify",
            "to": [_target("a1", "data.category == 'A'"), _target("b1", "data.category == 'B'")],
            "type": "conditional_parallel",
        },
        {"from": "a1", "to": "sub_a2"},
        {"from": "b1", "to": "b2"},
        {"from": ["sub_a2", "b2"], "to": "merge", "type": "join"},
    ]
    definition = _pipeline(executors, edges)

    result = await _run(definition, [_item("i-b", category="B")], [INNER_PIPELINES[kind]])

    assert not _called("a1")
    assert _inner_calls() == []
    assert _processed("b2") == ["i-b"]
    assert _invocations(result, "merge") == 1
    assert _ids(result.content) == ["i-b"]


@pytest.mark.parametrize("kind", INNER_KINDS)
async def test_sub_pipeline_that_is_the_second_step_of_a_branch_runs_when_items_are_routed(kind):
    executors = [_pass("classify"), _tag("a1"), _sub("sub_a2", INNER_PIPELINES[kind]["name"]), _tag("b1"), _merge()]
    edges = [
        {
            "from": "classify",
            "to": [_target("a1", "data.category == 'A'"), _target("b1", "data.category == 'B'")],
            "type": "conditional_parallel",
        },
        {"from": "a1", "to": "sub_a2"},
        {"from": ["sub_a2", "b1"], "to": "merge", "type": "join"},
    ]

    result = await _run(_pipeline(executors, edges), [_item("i-a", category="A")], [INNER_PIPELINES[kind]])

    assert _processed("a1") == ["i-a"]
    assert {sid for sid, _ids_ in _inner_calls()} >= {"inner_t1" if kind == "tags" else "inner_r1"}
    assert not _called("b1")
    assert _invocations(result, "merge") == 1
    assert _ids(result.content) == ["i-a"]


@pytest.mark.parametrize("kind", INNER_KINDS)
async def test_sub_pipeline_with_direct_output_is_not_run_when_nothing_is_routed_to_it(kind):
    # With allow_direct_output the outputs are not sent to the next steps, so there is no join here
    sub_step = _sub("sub_a", INNER_PIPELINES[kind]["name"], allow_direct_output=True)
    executors = [_pass("classify"), sub_step, _tag("b_step")]
    edges = [
        {
            "from": "classify",
            "to": [_target("sub_a", "data.category == 'A'"), _target("b_step", "data.category == 'B'")],
            "type": "conditional_parallel",
        }
    ]

    result = await _run(_pipeline(executors, edges), [_item("i-b", category="B")], [INNER_PIPELINES[kind]])

    assert _inner_calls() == []
    assert _processed("b_step") == ["i-b"]
    assert _ids(result.content) == ["i-b"]


async def test_sub_pipeline_with_direct_output_still_runs_when_items_are_routed_to_it():
    sub_step = _sub("sub_a", INNER_RAW["name"], allow_direct_output=True)
    executors = [_pass("classify"), sub_step, _tag("b_step")]
    edges = [
        {
            "from": "classify",
            "to": [_target("sub_a", "data.category == 'A'"), _target("b_step", "data.category == 'B'")],
            "type": "conditional_parallel",
        }
    ]

    await _run(_pipeline(executors, edges), [_item("i-a", category="A")], [INNER_RAW])

    assert RawStepExecutor.calls == [("inner_r1", ["i-a"], False)]
    assert not _called("b_step")


async def test_sub_pipeline_given_an_ordinary_empty_list_still_runs():
    # Only the not-routed marker is skipped; a run started with [] still goes through the inner pipeline
    definition = {"name": "routing", "executors": [_sub("sub", INNER_RAW["name"])], "execution_sequence": ["sub"]}

    await _run(definition, [], [INNER_RAW])

    assert RawStepExecutor.calls == [("inner_r1", [], False)]


async def test_building_a_pipeline_with_a_sub_pipeline_logs_no_warning(caplog):
    definition, subpipelines = _sub_branch_pipeline("raw")

    with caplog.at_level(logging.WARNING):
        await _build(definition, subpipelines)

    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING] == []


async def _sub_pipeline_executor(allow_direct_output: bool):
    from contentflow.pipeline._subworkflow import SubPipelineExecutor

    inner = await _build(INNER_RAW)
    return SubPipelineExecutor(inner, id="sub", allow_direct_output=allow_direct_output), inner


def _mock_context() -> MagicMock:
    ctx = MagicMock()
    ctx.send_message = AsyncMock()
    ctx.yield_output = AsyncMock()
    return ctx


async def test_sub_pipeline_executor_sends_a_fresh_not_routed_batch_without_running_the_inner_workflow():
    executor, inner = await _sub_pipeline_executor(allow_direct_output=False)
    marker = _marker()
    ctx = _mock_context()

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(inner, "run", AsyncMock(side_effect=AssertionError("the inner workflow must not run")))
        await executor._find_handler(marker)(marker, ctx)

    ctx.send_message.assert_awaited_once()
    sent = ctx.send_message.await_args.args[0]
    assert isinstance(sent, executors_base.NotRoutedBatch) and sent is not marker
    ctx.yield_output.assert_not_awaited()


async def test_sub_pipeline_executor_with_direct_output_sends_and_yields_nothing_for_a_not_routed_batch():
    executor, inner = await _sub_pipeline_executor(allow_direct_output=True)
    marker = _marker()
    ctx = _mock_context()

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(inner, "run", AsyncMock(side_effect=AssertionError("the inner workflow must not run")))
        await executor._find_handler(marker)(marker, ctx)

    ctx.send_message.assert_not_awaited()
    ctx.yield_output.assert_not_awaited()


async def test_sub_pipeline_executor_has_one_handler_for_any_input_and_keeps_the_framework_input_types():
    from agent_framework import WorkflowExecutor

    executor, inner = await _sub_pipeline_executor(allow_direct_output=False)
    reference = WorkflowExecutor(inner, id="reference")

    assert executor.input_types == reference.input_types
    assert executor.output_types == reference.output_types
    assert sorted(spec["name"] for spec in executor._handler_specs) == sorted(spec["name"] for spec in reference._handler_specs)

