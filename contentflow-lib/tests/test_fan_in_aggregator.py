"""Tests for FanInAggregator.

The workflow engine delivers a message to an executor by looking up the handler whose
declared input type matches the message (``Executor._find_handler``) and calling it. The
unit tests below go through that lookup, so they exercise the handler the pipeline really
picks, not only the aggregator's own handler method.
"""

from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml

from contentflow.executors.fan_in_aggregator import FanInAggregator
from contentflow.models import Content, ContentIdentifier
from contentflow.pipeline import PipelineExecutor, PipelineStatus


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_content(canonical_id: str, data: dict | None = None, summary: dict | None = None) -> Content:
    return Content(
        id=ContentIdentifier(canonical_id=canonical_id, unique_id=canonical_id),
        data=data or {},
        summary_data=summary or {},
    )


def _make_ctx() -> MagicMock:
    ctx = MagicMock()
    ctx.send_message = AsyncMock()
    ctx.yield_output = AsyncMock()
    return ctx


async def _deliver(executor: FanInAggregator, message) -> MagicMock:
    """Deliver a message as the workflow engine does and return the context to inspect."""
    ctx = _make_ctx()
    handler = executor._find_handler(message)
    await handler(message, ctx)
    return ctx


def _sent(ctx: MagicMock):
    ctx.send_message.assert_awaited_once()
    sent = ctx.send_message.await_args.args[0]
    ctx.yield_output.assert_awaited_once()
    assert ctx.yield_output.await_args.args[0] is sent
    return sent


def _ids(contents) -> list[str]:
    return [content.id.canonical_id for content in contents]


@pytest.fixture
def aggregator() -> FanInAggregator:
    # Fail on error: by default the base handler logs an error and passes the input through,
    # which would hide a failure behind an unchanged result.
    return FanInAggregator(id="merge", settings={"fail_pipeline_on_error": True})


# ---------------------------------------------------------------------------
# Handler level
# ---------------------------------------------------------------------------


async def test_single_item_is_aggregated_like_a_one_element_list(aggregator):
    item = _make_content("evt-1", {"category": "phishing"})

    ctx = await _deliver(aggregator, item)

    sent = _sent(ctx)
    assert isinstance(sent, list)
    assert _ids(sent) == ["evt-1"]
    assert sent[0].data == {"category": "phishing"}


async def test_single_item_gives_the_same_result_as_a_one_element_list(aggregator):
    single = await _deliver(aggregator, _make_content("evt-1", {"a": 1}, {"s": 1}))
    as_list = await _deliver(aggregator, [_make_content("evt-1", {"a": 1}, {"s": 1})])

    single_sent, list_sent = _sent(single), _sent(as_list)
    assert _ids(single_sent) == _ids(list_sent)
    assert [c.data for c in single_sent] == [c.data for c in list_sent]
    assert [c.summary_data for c in single_sent] == [c.summary_data for c in list_sent]


async def test_list_of_items_is_unchanged_and_keeps_order(aggregator):
    items = [_make_content("evt-2", {"x": 1}), _make_content("evt-1", {"y": 2})]

    ctx = await _deliver(aggregator, items)

    sent = _sent(ctx)
    assert _ids(sent) == ["evt-2", "evt-1"]
    assert [c.data for c in sent] == [{"x": 1}, {"y": 2}]


async def test_list_with_the_same_canonical_id_merges_fields_first_value_wins(aggregator):
    items = [
        _make_content("evt-1", {"a": 1, "shared": "first"}, {"s1": "one"}),
        _make_content("evt-1", {"b": 2, "shared": "second"}, {"s2": "two"}),
    ]

    ctx = await _deliver(aggregator, items)

    sent = _sent(ctx)
    assert _ids(sent) == ["evt-1"]
    assert sent[0].data == {"a": 1, "shared": "first", "b": 2}
    assert sent[0].summary_data == {"s1": "one", "s2": "two"}


async def test_list_of_lists_is_flattened_and_merged(aggregator):
    branches = [
        [_make_content("evt-1", {"a": 1}), _make_content("evt-2", {"c": 3})],
        [_make_content("evt-1", {"b": 2})],
    ]

    ctx = await _deliver(aggregator, branches)

    sent = _sent(ctx)
    assert _ids(sent) == ["evt-1", "evt-2"]
    assert sent[0].data == {"a": 1, "b": 2}
    assert sent[1].data == {"c": 3}


async def test_disabled_aggregator_sends_a_single_item_unchanged():
    disabled = FanInAggregator(id="merge", settings={"enabled": False})
    item = _make_content("evt-1")

    ctx = await _deliver(disabled, item)

    assert ctx.send_message.await_args.args[0] is item


# ---------------------------------------------------------------------------
# In-process pipeline: start -> (a, b) -> join -> fan_in_aggregator
# ---------------------------------------------------------------------------

JOIN_PIPELINE = {
    "pipeline": {
        "name": "fan_in_single_item",
        "executors": [
            {"id": "start", "type": "pass_through"},
            {"id": "a", "type": "pass_through"},
            {"id": "b", "type": "pass_through"},
            {"id": "merge", "type": "fan_in_aggregator", "settings": {}},
        ],
        "edges": [
            {"from": "start", "to": ["a", "b"], "type": "parallel"},
            {"from": ["a", "b"], "to": "merge", "type": "join", "wait_strategy": "all"},
        ],
    }
}


async def test_pipeline_join_of_single_item_branches_runs_and_aggregates(tmp_path):
    config_path = tmp_path / "pipeline.yaml"
    config_path.write_text(yaml.safe_dump(JOIN_PIPELINE), encoding="utf-8")
    item = _make_content("evt-1", {"category": "phishing"})

    executor = PipelineExecutor.from_config_file(
        config_path=config_path, pipeline_name="fan_in_single_item"
    )
    result = await executor.execute(item)

    assert result.status == PipelineStatus.COMPLETED, result.error
    assert result.error is None
    assert isinstance(result.content, list)
    assert _ids(result.content) == ["evt-1"]
    assert result.content[0].data == {"category": "phishing"}
