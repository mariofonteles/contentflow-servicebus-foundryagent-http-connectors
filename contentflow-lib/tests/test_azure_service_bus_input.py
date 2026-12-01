"""Unit tests for AzureServiceBusInputExecutor. Every Azure client is mocked; nothing uses the network."""

import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from contentflow.executors.azure_service_bus_input import AzureServiceBusInputExecutor

pytestmark = pytest.mark.asyncio


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

class FakeMessage:
    """Received message with the attributes the executor reads."""

    def __init__(
        self,
        body,
        message_id="msg-1",
        sequence_number=1,
        correlation_id=None,
        subject=None,
        content_type=None,
        session_id=None,
        enqueued_time_utc=None,
        delivery_count=1,
        application_properties=None,
    ):
        sections = [body] if isinstance(body, (bytes, str)) else list(body)
        self.body = (s.encode("utf-8") if isinstance(s, str) else s for s in sections)
        self.message_id = message_id
        self.sequence_number = sequence_number
        self.correlation_id = correlation_id
        self.subject = subject
        self.content_type = content_type
        self.session_id = session_id
        self.enqueued_time_utc = enqueued_time_utc
        self.delivery_count = delivery_count
        self.application_properties = application_properties


def _json_message(payload, **kwargs) -> FakeMessage:
    return FakeMessage(json.dumps(payload), **kwargs)


def _make_receiver(batches=None, peeked=None) -> MagicMock:
    receiver = MagicMock()
    receiver.receive_messages = AsyncMock(side_effect=list(batches or [[]]))
    receiver.peek_messages = AsyncMock(return_value=peeked or [])
    receiver.complete_message = AsyncMock()
    receiver.abandon_message = AsyncMock()
    receiver.dead_letter_message = AsyncMock()
    receiver.close = AsyncMock()
    return receiver


def _make_executor(receiver, **settings) -> AzureServiceBusInputExecutor:
    base = {"fully_qualified_namespace": "contoso", "queue_name": "input-q"}
    base.update(settings)
    executor = AzureServiceBusInputExecutor(id="sb_in", settings=base)

    connector = MagicMock()
    connector.namespace_label = executor.connector.namespace_label
    connector.initialize = AsyncMock()
    connector.cleanup = AsyncMock()
    connector.get_receiver = MagicMock(return_value=receiver)
    executor.connector = connector
    return executor


async def _crawl_all(executor):
    """Collect batches, reporting a successful hand-off for each."""
    batches = []
    async for contents, _more in executor.crawl():
        batches.append(contents)
        await executor.acknowledge_batch(contents, True)
    return batches


# ---------------------------------------------------------------------------
# Mapping and completion after hand-off
# ---------------------------------------------------------------------------

async def test_crawl_maps_message_to_content():
    """A message becomes a Content item with its body and Service Bus metadata."""
    enqueued = datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc)
    with_id = FakeMessage(
        [b'{"name": ', b'"report"}'],
        message_id="msg-1",
        sequence_number=42,
        correlation_id="corr-1",
        subject="doc.created",
        content_type="application/json",
        enqueued_time_utc=enqueued,
        delivery_count=2,
        application_properties={b"tenant": "t1", b"count": 3},
    )
    without_id = _json_message({"x": 1}, message_id=None, sequence_number=7)
    receiver = _make_receiver([[with_id, without_id], []])
    executor = _make_executor(receiver, batch_size=2)

    batches = await _crawl_all(executor)

    assert len(batches) == 1
    first, second = batches[0]

    assert first.id.canonical_id == "msg-1"
    assert first.id.unique_id == "msg-1"
    assert first.id.source_type == "azure_service_bus"
    assert first.id.source_name == "contoso.servicebus.windows.net/input-q"
    assert first.data["body"] == {"name": "report"}
    metadata = first.data["service_bus"]
    assert metadata["message_id"] == "msg-1"
    assert metadata["sequence_number"] == 42
    assert metadata["correlation_id"] == "corr-1"
    assert metadata["subject"] == "doc.created"
    assert metadata["content_type"] == "application/json"
    assert metadata["session_id"] is None
    assert metadata["enqueued_time_utc"] == enqueued.isoformat()
    assert metadata["delivery_count"] == 2
    assert metadata["application_properties"] == {"tenant": "t1", "count": 3}
    assert metadata["entity"] == "input-q"
    assert metadata["source"] == "contoso.servicebus.windows.net/input-q"
    assert "blob_reference" not in metadata
    assert "peeked" not in metadata

    assert second.id.canonical_id == "sb-7"
    assert second.id.unique_id == "sb-7"

    receiver.receive_messages.assert_any_await(max_message_count=2, max_wait_time=5.0)


async def test_acknowledge_success_completes_messages():
    """A message is completed only after the worker reports a successful hand-off."""
    message = _json_message({"a": 1})
    receiver = _make_receiver([[message], []])
    executor = _make_executor(receiver)

    gen = executor.crawl()
    contents, more = await gen.__anext__()
    assert more is True
    receiver.complete_message.assert_not_awaited()

    await executor.acknowledge_batch(contents, True)
    receiver.complete_message.assert_awaited_once_with(message)

    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()

    receiver.abandon_message.assert_not_awaited()
    receiver.dead_letter_message.assert_not_awaited()
    receiver.complete_message.assert_awaited_once()
    receiver.close.assert_awaited_once()
    executor.connector.cleanup.assert_awaited_once()


async def test_complete_failure_is_contained():
    """A failing complete call does not abort acknowledgment of the other messages."""
    first = _json_message({"a": 1}, message_id="m1", sequence_number=1)
    second = _json_message({"a": 2}, message_id="m2", sequence_number=2)
    receiver = _make_receiver([[first, second], []])

    async def complete(message):
        if message is first:
            raise RuntimeError("lock lost")

    receiver.complete_message = AsyncMock(side_effect=complete)
    executor = _make_executor(receiver, batch_size=2)

    gen = executor.crawl()
    contents, _ = await gen.__anext__()
    await executor.acknowledge_batch(contents, True)

    assert receiver.complete_message.await_count == 2
    receiver.complete_message.assert_any_await(second)

    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()


# ---------------------------------------------------------------------------
# Abandon on failure and at the end of the crawl
# ---------------------------------------------------------------------------

async def test_acknowledge_failure_abandons_messages():
    """A failed hand-off abandons the message so Service Bus redelivers it."""
    message = _json_message({"a": 1})
    receiver = _make_receiver([[message], []])
    executor = _make_executor(receiver)

    gen = executor.crawl()
    contents, _ = await gen.__anext__()
    await executor.acknowledge_batch(contents, False, "queue unavailable")

    receiver.abandon_message.assert_awaited_once_with(message)
    receiver.complete_message.assert_not_awaited()

    with pytest.raises(StopAsyncIteration):
        await gen.__anext__()

    # Already settled: nothing is abandoned a second time
    receiver.abandon_message.assert_awaited_once()


async def test_end_crawl_abandons_pending_messages():
    """Messages not acknowledged when the crawl ends are abandoned and resources are released."""
    message = _json_message({"a": 1})
    receiver = _make_receiver([[message], []])
    executor = _make_executor(receiver)

    gen = executor.crawl()
    await gen.__anext__()

    await executor.end_crawl()

    receiver.abandon_message.assert_awaited_once_with(message)
    receiver.complete_message.assert_not_awaited()
    receiver.close.assert_awaited_once()
    executor.connector.cleanup.assert_awaited_once()

    # Repeated calls are safe and do not settle again
    await executor.end_crawl()
    receiver.abandon_message.assert_awaited_once()
    receiver.close.assert_awaited_once()

    await gen.aclose()


# ---------------------------------------------------------------------------
# Invalid messages are dead-lettered
# ---------------------------------------------------------------------------

async def test_invalid_json_is_dead_lettered():
    """A body that is not JSON is dead-lettered when JSON is required; valid messages still flow."""
    invalid = FakeMessage("this is not json", message_id="bad")
    valid = _json_message({"ok": True}, message_id="good")
    receiver = _make_receiver([[invalid, valid], []])
    executor = _make_executor(receiver, require_json_body=True, batch_size=2)

    batches = await _crawl_all(executor)

    assert [c.id.unique_id for batch in batches for c in batch] == ["good"]
    receiver.dead_letter_message.assert_awaited_once()
    args, kwargs = receiver.dead_letter_message.await_args
    assert args == (invalid,)
    assert kwargs["reason"] == "InvalidMessage"
    assert "JSON" in kwargs["error_description"]
    receiver.complete_message.assert_awaited_once_with(valid)
    receiver.abandon_message.assert_not_awaited()


async def test_disallowed_blob_account_is_dead_lettered():
    """A blob reference to a storage account other than the allowed one is dead-lettered."""
    message = _json_message(
        {"data": {"url": "https://other.blob.core.windows.net/docs/file.pdf"}}, message_id="m"
    )
    receiver = _make_receiver([[message], []])
    executor = _make_executor(
        receiver,
        blob_reference_field="data.url",
        allowed_blob_storage_account="allowedaccount",
    )

    batches = await _crawl_all(executor)

    assert batches == []
    receiver.dead_letter_message.assert_awaited_once()
    args, kwargs = receiver.dead_letter_message.await_args
    assert args == (message,)
    assert "not allowed" in kwargs["error_description"]
    receiver.complete_message.assert_not_awaited()


# ---------------------------------------------------------------------------
# Robustness and blob reference validation
# ---------------------------------------------------------------------------

async def test_blob_reference_requires_allowed_account():
    """A blob reference field without the allowed storage account is rejected at init."""
    with pytest.raises(ValueError, match="allowed_blob_storage_account"):
        _make_executor(_make_receiver(), blob_reference_field="data.url")


async def test_blob_reference_validation_rules():
    """The host must be <account>.blob.<suffix>; explicit accounts must match the allowed account."""
    bodies = {
        "bad-host": {"u": "https://stacct.blob./docs/f.pdf"},
        "no-suffix": {"u": "https://stacct.blob/docs/f.pdf"},
        "no-account": {"u": "https://.blob.core.windows.net/docs/f.pdf"},
        "not-blob": {"u": "https://stacct.file.core.windows.net/docs/f.pdf"},
        "obj-other": {"u": {"account": "other", "container": "docs", "path": "f.pdf"}},
    }
    messages = [_json_message(body, message_id=key) for key, body in bodies.items()]
    good = _json_message(
        {"u": "https://STACCT.blob.core.usgovcloudapi.net/docs/f.pdf"}, message_id="good"
    )
    receiver = _make_receiver([messages + [good], []])
    executor = _make_executor(
        receiver,
        batch_size=10,
        blob_reference_field="u",
        allowed_blob_storage_account="stacct",
    )

    batches = await _crawl_all(executor)

    assert [c.id.unique_id for batch in batches for c in batch] == ["good"]
    assert receiver.dead_letter_message.await_count == len(bodies)


async def test_mapping_error_is_dead_lettered():
    """An unexpected mapping error dead-letters that message without aborting the crawl."""
    broken = _json_message({"a": 1}, message_id="broken")
    fine = _json_message({"a": 2}, message_id="fine")
    receiver = _make_receiver([[broken, fine], []])
    executor = _make_executor(receiver, batch_size=2)

    original = executor._map_message

    def flaky(message):
        if message is broken:
            raise LookupError("secret body content")
        return original(message)

    executor._map_message = flaky

    batches = await _crawl_all(executor)

    assert [c.id.unique_id for batch in batches for c in batch] == ["fine"]
    receiver.dead_letter_message.assert_awaited_once()
    args, kwargs = receiver.dead_letter_message.await_args
    assert args == (broken,)
    assert kwargs["reason"] == "InvalidMessage"
    assert "LookupError" in kwargs["error_description"]
    assert "secret" not in kwargs["error_description"]
    receiver.complete_message.assert_awaited_once_with(fine)


# ---------------------------------------------------------------------------
# Blob references map the content identifier
# ---------------------------------------------------------------------------

async def test_blob_reference_url_maps_identifier():
    """A blob URL in the body sets container, path and filename on the identifier."""
    message = _json_message(
        {"data": {"url": "https://stacct.blob.core.windows.net/docs/folder/my%20file.pdf"}},
        message_id="m",
    )
    receiver = _make_receiver([[message], []])
    executor = _make_executor(
        receiver,
        blob_reference_field="data.url",
        allowed_blob_storage_account="StAcct",
    )

    batches = await _crawl_all(executor)

    content = batches[0][0]
    assert content.id.source_type == "azure_blob"
    assert content.id.source_name == "stacct"
    assert content.id.canonical_id == "m"
    assert content.id.unique_id == "m"
    assert content.id.container == "docs"
    assert content.id.path == "folder/my file.pdf"
    assert content.id.filename == "my file.pdf"
    assert content.data["service_bus"]["source"] == "contoso.servicebus.windows.net/input-q"
    assert content.data["service_bus"]["blob_reference"] == {
        "account": "stacct",
        "container": "docs",
        "path": "folder/my file.pdf",
    }
    receiver.dead_letter_message.assert_not_awaited()


async def test_blob_reference_object_maps_identifier():
    """An object with container and path sets the identifier; the allowed account fills a missing one."""
    message = _json_message({"file": {"container": "inbox", "path": "a/b/report.docx"}}, message_id="m")
    receiver = _make_receiver([[message], []])
    executor = _make_executor(
        receiver,
        blob_reference_field="file",
        allowed_blob_storage_account="stacct",
    )

    batches = await _crawl_all(executor)

    content = batches[0][0]
    assert content.id.source_type == "azure_blob"
    assert content.id.source_name == "stacct"
    assert content.id.container == "inbox"
    assert content.id.path == "a/b/report.docx"
    assert content.id.filename == "report.docx"
    assert content.data["service_bus"]["source"] == "contoso.servicebus.windows.net/input-q"
    assert content.data["service_bus"]["blob_reference"]["account"] == "stacct"

    # A reference without a path cannot be mapped
    incomplete = _json_message({"file": {"container": "inbox"}}, message_id="m2")
    receiver = _make_receiver([[incomplete], []])
    executor = _make_executor(receiver, blob_reference_field="file", allowed_blob_storage_account="stacct")
    assert await _crawl_all(executor) == []
    receiver.dead_letter_message.assert_awaited_once()


# ---------------------------------------------------------------------------
# Topic subscription
# ---------------------------------------------------------------------------

async def test_topic_subscription_receiver():
    """A topic subscription source opens a subscription receiver and labels the source."""
    message = _json_message({"a": 1}, message_id="t1")
    receiver = _make_receiver([[message], []])
    executor = _make_executor(receiver, queue_name=None, topic_name="events", subscription_name="contentflow")

    batches = await _crawl_all(executor)

    executor.connector.get_receiver.assert_called_once_with(
        queue_name=None, topic_name="events", subscription_name="contentflow"
    )
    content = batches[0][0]
    assert content.id.source_name == "contoso.servicebus.windows.net/events/subscriptions/contentflow"
    assert content.data["service_bus"]["entity"] == "events/subscriptions/contentflow"

    base = {"fully_qualified_namespace": "contoso"}
    with pytest.raises(ValueError):
        AzureServiceBusInputExecutor(id="x", settings=base)
    with pytest.raises(ValueError):
        AzureServiceBusInputExecutor(id="x", settings={**base, "topic_name": "events"})
    with pytest.raises(ValueError):
        AzureServiceBusInputExecutor(
            id="x",
            settings={**base, "queue_name": "q", "topic_name": "events", "subscription_name": "s"},
        )


# ---------------------------------------------------------------------------
# Empty source
# ---------------------------------------------------------------------------

async def test_empty_source_yields_nothing():
    """An empty queue yields no batches and releases the receiver."""
    receiver = _make_receiver([[]])
    executor = _make_executor(receiver)

    batches = await _crawl_all(executor)

    assert batches == []
    receiver.receive_messages.assert_awaited_once()
    receiver.complete_message.assert_not_awaited()
    receiver.abandon_message.assert_not_awaited()
    receiver.close.assert_awaited_once()
    executor.connector.cleanup.assert_awaited_once()


# ---------------------------------------------------------------------------
# In-process runs peek without settling
# ---------------------------------------------------------------------------

async def test_process_input_peeks_without_settling():
    """process_input peeks messages, marks them as peeked, and never settles or receives them."""
    peeked = [_json_message({"a": 1}, message_id="p1"), FakeMessage("not json", message_id="p2")]
    receiver = _make_receiver(peeked=peeked)
    executor = _make_executor(receiver, batch_size=5, require_json_body=True)

    contents = await executor.process_input([], MagicMock())

    assert [c.id.unique_id for c in contents] == ["p1"]
    assert contents[0].data["service_bus"]["peeked"] is True
    receiver.peek_messages.assert_awaited_once_with(max_message_count=5)
    receiver.receive_messages.assert_not_awaited()
    receiver.complete_message.assert_not_awaited()
    receiver.abandon_message.assert_not_awaited()
    receiver.dead_letter_message.assert_not_awaited()
    receiver.close.assert_awaited_once()
    executor.connector.cleanup.assert_awaited_once()


async def test_peek_skips_message_that_fails_mapping():
    """A peeked message whose mapping raises is skipped; the others are returned and nothing is settled."""
    broken = _json_message({"a": 1}, message_id="broken")
    fine = _json_message({"a": 2}, message_id="fine")
    receiver = _make_receiver(peeked=[broken, fine])
    executor = _make_executor(receiver, batch_size=5)

    original = executor._map_message

    def flaky(message):
        if message is broken:
            raise LookupError("secret body content")
        return original(message)

    executor._map_message = flaky

    contents = await executor.process_input([], MagicMock())

    assert [c.id.unique_id for c in contents] == ["fine"]
    receiver.complete_message.assert_not_awaited()
    receiver.abandon_message.assert_not_awaited()
    receiver.dead_letter_message.assert_not_awaited()
    receiver.close.assert_awaited_once()
    executor.connector.cleanup.assert_awaited_once()
