"""Unit tests for AzureServiceBusOutputExecutor. The connector is mocked; nothing uses the network."""

import json
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest

from contentflow.executors.azure_service_bus_output_executor import AzureServiceBusOutputExecutor
from contentflow.models import Content, ContentIdentifier

pytestmark = pytest.mark.asyncio


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_content(data=None, unique_id="doc-1") -> Content:
    return Content(
        id=ContentIdentifier(canonical_id=unique_id, unique_id=unique_id),
        data=data or {},
    )


def _make_executor(**settings) -> AzureServiceBusOutputExecutor:
    base = {"fully_qualified_namespace": "contoso", "entity_name": "output-q"}
    base.update(settings)
    executor = AzureServiceBusOutputExecutor(id="sb_out", settings=base)
    executor.connector = MagicMock()
    executor.connector.send_message = AsyncMock()
    return executor


def _sent_message(executor):
    executor.connector.send_message.assert_awaited_once()
    entity, message = executor.connector.send_message.await_args.args
    return entity, message


def _body_json(message):
    return json.loads(b"".join(message.body).decode("utf-8"))


# ---------------------------------------------------------------------------
# Message construction
# ---------------------------------------------------------------------------

async def test_json_message():
    """The default format sends the whole content item as JSON with a deterministic message ID."""
    executor = _make_executor()
    content = _make_content({"text": "hello"})

    result = await executor.process_content_item(content)

    entity, message = _sent_message(executor)
    assert entity == "output-q"
    assert message.message_id == "doc-1-sb_out"
    assert message.content_type == "application/json"
    body = _body_json(message)
    assert body["id"]["unique_id"] == "doc-1"
    assert body["data"]["text"] == "hello"
    assert result is content


async def test_cloudevents_message():
    """The cloudevents format wraps the body in a structured CloudEvents envelope."""
    executor = _make_executor(
        message_format="cloudevents",
        content_field="result",
        subject_template="doc/{id.unique_id}",
    )
    content = _make_content({"result": {"summary": "done"}})

    await executor.process_content_item(content)

    _, message = _sent_message(executor)
    assert message.content_type == "application/cloudevents+json"
    assert message.subject == "doc/doc-1"
    envelope = _body_json(message)
    assert envelope["specversion"] == "1.0"
    assert envelope["id"] == "doc-1-sb_out"
    assert envelope["source"] == "/contentflow/sb_out"
    assert envelope["type"] == "contentflow.content.processed"
    assert envelope["subject"] == "doc/doc-1"
    assert envelope["datacontenttype"] == "application/json"
    assert envelope["data"] == {"summary": "done"}
    assert envelope["time"]

    with pytest.raises(ValueError, match="message_format"):
        _make_executor(message_format="xml")


async def test_message_properties_and_summary():
    """Templates, correlation ID, application properties and TTL are applied; the summary records the send."""
    executor = _make_executor(
        content_field="result",
        message_id_template="{id.unique_id}-{kind}",
        correlation_id_field="corr",
        application_properties={"static": "yes"},
        application_property_fields="tenant.name,missing.field",
        time_to_live_seconds=60,
    )
    content = _make_content(
        {"result": {"ok": True}, "corr": "c-1", "kind": "final", "tenant": {"name": "acme"}}
    )

    await executor.process_content_item(content)

    _, message = _sent_message(executor)
    assert message.message_id == "doc-1-final"
    assert message.correlation_id == "c-1"
    assert message.application_properties == {"static": "yes", "tenant_name": "acme"}
    assert message.time_to_live == timedelta(seconds=60)
    assert _body_json(message) == {"ok": True}

    summary = content.summary_data["service_bus_output"]
    assert summary["entity"] == "output-q"
    assert summary["message_id"] == "doc-1-final"
    assert summary["status"] == "sent"
    assert summary["sent_at"]
    assert "error" not in summary


# ---------------------------------------------------------------------------
# Send errors
# ---------------------------------------------------------------------------

async def test_send_error_recorded_and_raised():
    """A send failure is recorded in the summary and re-raised to the caller."""
    executor = _make_executor()
    executor.connector.send_message = AsyncMock(side_effect=RuntimeError("boom"))
    content = _make_content({"text": "hello"})

    with pytest.raises(RuntimeError, match="boom"):
        await executor.process_content_item(content)

    summary = content.summary_data["service_bus_output"]
    assert summary["status"] == "error"
    assert summary["error"] == "boom"
    assert summary["entity"] == "output-q"
    assert summary["message_id"] == "doc-1-sb_out"


async def test_connector_released_after_run():
    """The connector is released after each process_input call and re-initializes on the next."""

    class FakeConnector:
        def __init__(self):
            self.initialized = False
            self.initialize_count = 0
            self.cleanup_count = 0
            self.sent = []

        async def send_message(self, entity, message):
            if not self.initialized:
                self.initialized = True
                self.initialize_count += 1
            self.sent.append(message.message_id)

        async def cleanup(self):
            self.cleanup_count += 1
            self.initialized = False

    executor = _make_executor()
    connector = FakeConnector()
    executor.connector = connector

    first = await executor.process_input(_make_content({"a": 1}, unique_id="d1"), MagicMock())
    assert connector.cleanup_count == 1
    assert first.summary_data["service_bus_output"]["status"] == "sent"

    await executor.process_input([_make_content({"a": 2}, unique_id="d2")], MagicMock())
    assert connector.cleanup_count == 2
    assert connector.initialize_count == 2
    assert connector.sent == ["d1-sb_out", "d2-sb_out"]

    # A cleanup failure is logged, not raised
    connector.cleanup = AsyncMock(side_effect=RuntimeError("close failed"))
    result = await executor.process_input(_make_content({"a": 3}, unique_id="d3"), MagicMock())
    assert result.summary_data["service_bus_output"]["status"] == "sent"
