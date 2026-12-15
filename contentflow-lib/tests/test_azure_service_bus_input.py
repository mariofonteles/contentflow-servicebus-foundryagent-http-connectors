"""Unit tests for AzureServiceBusInputExecutor. Every Azure client is mocked; nothing uses the network."""

import json
import logging
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from jsonschema.validators import validator_for
from referencing import Registry
from referencing.exceptions import Unresolvable

from contentflow.executors.azure_service_bus_input import AzureServiceBusInputExecutor
from contentflow.executors.executor_registry import ExecutorRegistry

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


# ---------------------------------------------------------------------------
# Content checks (required_fields, json_schema): initialization and catalog
# ---------------------------------------------------------------------------

_SENTINEL = "zz-sentinel-7f3a"


def _new_executor(**settings) -> AzureServiceBusInputExecutor:
    """Create an executor without a receiver (initialization checks only)."""
    base = {"fully_qualified_namespace": "contoso", "queue_name": "input-q"}
    base.update(settings)
    return AzureServiceBusInputExecutor(id="sb_in", settings=base)


@pytest.mark.parametrize(
    "schema",
    [
        "{not json " + _SENTINEL,
        json.dumps(["a", _SENTINEL]),
        ["a", _SENTINEL],
        {"type": 5, "title": _SENTINEL},
        {"properties": {_SENTINEL: {"$ref": "https://example.invalid/s.json"}}},
        {"title": _SENTINEL, "properties": {"a": {"$ref": "#/$defs/absent"}}},
        {"title": _SENTINEL, "properties": {"a": {"$ref": "#unknownanchor"}}},
        {"title": _SENTINEL, "properties": {"a": {"$ref": "other.json#/x"}}},
        {"$schema": ["x", _SENTINEL]},
        {"$schema": 5, "title": _SENTINEL},
        {"$schema": {"a": _SENTINEL}},
        {"title": _SENTINEL, "$defs": {"unused": {"$ref": "#/nowhere"}}},
    ],
    ids=[
        "invalid-json-text",
        "list-as-text",
        "list-object",
        "invalid-schema",
        "remote-ref",
        "missing-local-ref",
        "unknown-anchor",
        "relative-ref",
        "schema-keyword-list",
        "schema-keyword-number",
        "schema-keyword-object",
        "unresolvable-ref-in-unused-def",
    ],
)
async def test_checks_ac07_invalid_json_schema_fails_init(schema):
    """An invalid schema fails creation with an error that names the setting and hides the schema."""
    with pytest.raises(ValueError, match="json_schema") as excinfo:
        _new_executor(json_schema=schema)

    text = str(excinfo.value)
    assert "sb_in" in text
    assert _SENTINEL not in text
    assert "example.invalid" not in text
    assert "absent" not in text
    assert "unknownanchor" not in text
    assert "other.json" not in text
    assert excinfo.value.__cause__ is None


async def test_checks_ac07_json_schema_text_and_env_var(monkeypatch):
    """The schema may be an object, JSON text, or an environment variable holding JSON text."""
    schema = {
        "type": "object",
        "properties": {
            "a": {"$ref": "#/$defs/name"},
            "b": {"$ref": "#named"},
            "tree": {"$ref": "#"},
        },
        "$defs": {"name": {"type": "string"}, "other": {"$anchor": "named", "type": "integer"}},
    }
    text = json.dumps(schema)
    monkeypatch.setenv("SB_TEST_JSON_SCHEMA", text)

    from_object = _new_executor(json_schema=schema)
    from_text = _new_executor(json_schema=text)
    from_env = _new_executor(json_schema="${SB_TEST_JSON_SCHEMA}")

    for executor in (from_object, from_text, from_env):
        validator = executor._schema_validator
        assert validator is not None
        assert validator.is_valid({"a": "x", "b": 1, "tree": {"a": "y"}})
        assert not validator.is_valid({"a": 1})

    assert _new_executor()._schema_validator is None


@pytest.mark.parametrize(
    "value",
    [123, [""], ["a..b"], [1], "a,,b", ",", {"a": 1}, ["a", "  "], [".a"], ["a."], True],
)
async def test_checks_ac08_invalid_required_fields_fails_init(value):
    """A value that is not a list of non-empty dotted paths fails creation naming the setting."""
    with pytest.raises(ValueError, match="required_fields") as excinfo:
        _new_executor(required_fields=value)

    assert "sb_in" in str(excinfo.value)


async def test_checks_ac08_required_fields_list_and_comma_text():
    """Both accepted forms produce the same parsed paths; no setting means no paths."""
    from_list = _new_executor(required_fields=["incident.id", "severity"])
    from_text = _new_executor(required_fields=" incident.id , severity ")

    assert from_list.required_fields == [["incident", "id"], ["severity"]]
    assert from_text.required_fields == [["incident", "id"], ["severity"]]
    assert _new_executor().required_fields == []
    assert _new_executor(required_fields=[]).required_fields == []


def _validation_raises_referencing_error(schema, instance) -> bool:
    """True when validating the instance with jsonschema (no remote retrieval) fails to resolve a reference."""
    validator = validator_for(schema)(schema, registry=Registry())
    try:
        list(validator.iter_errors(instance))
    except Exception as e:
        assert isinstance(e.__cause__, Unresolvable)
        return True
    return False


_ANCHOR_IN_NESTED_ID = {
    "properties": {
        "p": {
            "$id": "https://example.invalid/sub",
            "$defs": {"x": {"$anchor": "a", "type": "string"}},
            "$ref": "#a",
        }
    }
}
_ANCHOR_IN_UNKNOWN_KEYWORD = {"properties": {"p": {"$ref": "#z"}}, "x-ext": {"$anchor": "z"}}
_POINTER_FROM_DEF_WITH_ID = {
    "$defs": {
        "t": {"type": "string"},
        "u": {"$id": "https://example.invalid/u", "$ref": "#/$defs/t"},
    },
    "properties": {"p": {"$ref": "#/$defs/u"}},
}
_POINTER_INSIDE_DEF_WITH_ID = {
    "$defs": {
        "u": {
            "$id": "https://example.invalid/u",
            "$defs": {"t": {"type": "string"}},
            "$ref": "#/$defs/t",
        },
    },
    "properties": {"p": {"$ref": "#/$defs/u"}},
}
_BAD_REF_IN_UNKNOWN_KEYWORD_TARGET = {
    "properties": {"p": {"$ref": "#/x-ext/s"}},
    "x-ext": {"s": {"$ref": "#/nowhere"}},
}
_REF_SHAPED_DATA = {
    "properties": {
        "$ref": {"type": "string"},
        "k": {"enum": [{"$ref": "https://example.invalid/x"}]},
    }
}


@pytest.mark.parametrize(
    "schema, instance, resolvable",
    [
        (_ANCHOR_IN_NESTED_ID, {"p": 1}, True),
        (_ANCHOR_IN_UNKNOWN_KEYWORD, {"p": 1}, False),
        (_POINTER_FROM_DEF_WITH_ID, {"p": 1}, False),
        (_POINTER_INSIDE_DEF_WITH_ID, {"p": 1}, True),
        (_BAD_REF_IN_UNKNOWN_KEYWORD_TARGET, {"p": 1}, False),
        (_REF_SHAPED_DATA, {"$ref": "x", "k": {"$ref": "https://example.invalid/x"}}, True),
        ({"properties": {"a": {"$ref": "#/$defs/s"}}, "$defs": {"s": {"type": "string"}}}, {"a": 1}, True),
        ({"properties": {"a": {"$ref": "https://example.invalid/s.json"}}}, {"a": 1}, False),
        ({"properties": {"a": {"$ref": "#/$defs/absent"}}}, {"a": 1}, False),
        ({"$schema": "http://json-schema.org/draft-07/schema#", "definitions": {"s": {"type": "string"}},
          "properties": {"a": {"$ref": "#/definitions/s"}}}, {"a": 1}, True),
    ],
    ids=[
        "anchor-in-nested-id",
        "anchor-in-unknown-keyword",
        "pointer-from-def-with-id",
        "pointer-inside-def-with-id",
        "bad-ref-behind-unknown-keyword",
        "ref-shaped-data",
        "local-pointer",
        "remote",
        "missing-pointer",
        "draft-07-definitions",
    ],
)
async def test_checks_ac07_reference_resolution_matches_jsonschema(schema, instance, resolvable):
    """Creation fails exactly when jsonschema would raise a referencing error while validating."""
    assert _validation_raises_referencing_error(schema, instance) is (not resolvable)

    if resolvable:
        executor = _new_executor(json_schema=schema)
        assert executor._schema_validator is not None
    else:
        with pytest.raises(ValueError, match="json_schema") as excinfo:
            _new_executor(json_schema=schema)
        assert "example.invalid" not in str(excinfo.value)
        assert excinfo.value.__cause__ is None


async def test_checks_ac13_catalog_declares_content_check_settings():
    """required_fields and json_schema are discoverable in the default catalog with their metadata."""
    info = ExecutorRegistry.load_default_catalog().get_executor_info("azure_service_bus_input")
    assert info is not None

    required_fields = info.settings_schema["required_fields"]
    json_schema = info.settings_schema["json_schema"]

    assert required_fields.type == "array"
    assert json_schema.type == "object"
    assert json_schema.ui_component == "json"
    for setting in (required_fields, json_schema):
        assert setting.title
        assert setting.description
        assert setting.required is False
        assert setting.default is None
    assert "ContentValidationFailed" in required_fields.description
    assert "ContentValidationFailed" in json_schema.description
    assert "${" in json_schema.description
    assert "content checks" in info.description.lower()


# ---------------------------------------------------------------------------
# Content checks: required fields
# ---------------------------------------------------------------------------

def _dead_letter_call(receiver):
    """Return (args, kwargs) of the single dead-letter call."""
    receiver.dead_letter_message.assert_awaited_once()
    return receiver.dead_letter_message.await_args


async def _crawl_with(messages, **settings):
    """Crawl one batch of messages with the given settings. Returns (receiver, executor, yielded ids)."""
    receiver = _make_receiver([list(messages), []])
    executor = _make_executor(receiver, batch_size=max(len(messages), 1), **settings)
    batches = await _crawl_all(executor)
    return receiver, executor, [c.id.unique_id for batch in batches for c in batch]


async def test_checks_ac01_missing_required_field_is_dead_lettered():
    """A message without a required field is dead-lettered with its path, and no content is yielded."""
    message = _json_message(
        {"severity": "high", "note": _SENTINEL, "incident": {"name": _SENTINEL}}, message_id="m1"
    )

    receiver, executor, yielded = await _crawl_with(
        [message], required_fields=["incident.id", "severity"]
    )

    assert yielded == []
    args, kwargs = _dead_letter_call(receiver)
    assert args == (message,)
    assert kwargs["reason"] == "ContentValidationFailed"
    description = kwargs["error_description"]
    assert "incident.id" in description
    assert "severity" not in description
    assert _SENTINEL not in description
    receiver.complete_message.assert_not_awaited()
    receiver.abandon_message.assert_not_awaited()
    assert executor._pending == {}


async def test_checks_ac01_non_object_traversal_and_array_body():
    """A path through a non-object, or a JSON array body, counts as missing."""
    through_string = _json_message({"incident": "text", "severity": "high"}, message_id="s")
    array_body = FakeMessage(json.dumps(["incident", "severity"]), message_id="a")
    receiver, _, yielded = await _crawl_with(
        [through_string, array_body], required_fields=["incident.id", "severity"]
    )

    assert yielded == []
    assert receiver.dead_letter_message.await_count == 2
    by_message = {call.args[0]: call.kwargs for call in receiver.dead_letter_message.await_args_list}
    assert "incident.id" in by_message[through_string]["error_description"]
    assert "severity" not in by_message[through_string]["error_description"]
    assert "incident.id" in by_message[array_body]["error_description"]
    assert "severity" in by_message[array_body]["error_description"]


async def test_checks_ac01_checks_run_before_blob_reference():
    """Content checks run first: a failing message is rejected with ContentValidationFailed."""
    message = _json_message({"u": "https://other.blob.core.windows.net/docs/f.pdf"}, message_id="b")

    receiver, _, yielded = await _crawl_with(
        [message],
        required_fields=["incident.id"],
        blob_reference_field="u",
        allowed_blob_storage_account="stacct",
    )

    assert yielded == []
    _, kwargs = _dead_letter_call(receiver)
    assert kwargs["reason"] == "ContentValidationFailed"


@pytest.mark.parametrize("empty", [None, "", "   ", "\t\n", [], {}], ids=repr)
async def test_checks_ac02_empty_required_field_is_dead_lettered(empty):
    """Null, blank text, an empty list, and an empty object count as empty."""
    message = _json_message({"incident": {"id": "i-1"}, "severity": empty}, message_id="e")

    receiver, _, yielded = await _crawl_with([message], required_fields="incident.id, severity")

    assert yielded == []
    _, kwargs = _dead_letter_call(receiver)
    assert kwargs["reason"] == "ContentValidationFailed"
    assert "severity" in kwargs["error_description"]
    assert "incident.id" not in kwargs["error_description"]


async def test_checks_ac02_zero_and_false_are_present():
    """Zero and false are legitimate values, not empty."""
    zero = _json_message({"incident": {"id": 0}, "severity": False}, message_id="z")

    receiver, _, yielded = await _crawl_with([zero], required_fields=["incident.id", "severity"])

    assert yielded == ["z"]
    receiver.dead_letter_message.assert_not_awaited()
    receiver.complete_message.assert_awaited_once_with(zero)


def _valid_event(message_id="v1"):
    return _json_message(
        {"incident": {"id": "i-1"}, "severity": "high", "extra": [1, 2]},
        message_id=message_id,
        sequence_number=11,
        subject="incident.created",
        application_properties={"tenant": "t1"},
    )


_EVENT_SCHEMA = {
    "type": "object",
    "required": ["incident", "severity"],
    "properties": {
        "incident": {"type": "object", "required": ["id"], "properties": {"id": {"type": "string"}}},
        "severity": {"enum": ["low", "high"]},
    },
}


async def test_checks_ac04_valid_message_content_unchanged():
    """A conforming message maps to the same content with and without checks and completes after hand-off."""
    plain = _make_executor(_make_receiver())
    checked = _make_executor(
        _make_receiver(),
        required_fields=["incident.id", "severity"],
        json_schema=_EVENT_SCHEMA,
    )

    expected, expected_problem = plain._map_message(_valid_event())
    actual, actual_problem = checked._map_message(_valid_event())

    assert expected_problem is None and actual_problem is None
    assert actual.data == expected.data
    assert actual.id.model_dump() == expected.id.model_dump()

    message = _valid_event()
    receiver = _make_receiver([[message], []])
    executor = _make_executor(receiver, required_fields="incident.id", json_schema=json.dumps(_EVENT_SCHEMA))
    batches = []
    async for contents, _more in executor.crawl():
        batches.append(contents)
        receiver.complete_message.assert_not_awaited()
        await executor.acknowledge_batch(contents, True)

    assert [c.id.unique_id for batch in batches for c in batch] == ["v1"]
    receiver.complete_message.assert_awaited_once_with(message)
    receiver.dead_letter_message.assert_not_awaited()


async def test_checks_ac04_parse_json_body_false_still_checks_parsed_json():
    """With parse_json_body off, checks still run on the parsed JSON and the content keeps the text."""
    valid = _json_message({"a": 1}, message_id="ok")
    invalid = _json_message({"b": 1}, message_id="bad")

    receiver, executor, yielded = await _crawl_with(
        [valid, invalid], required_fields=["a"], parse_json_body=False
    )

    assert yielded == ["ok"]
    assert receiver.dead_letter_message.await_args.args == (invalid,)
    content, _ = executor._map_message(_json_message({"a": 1}))
    assert content.data["body"] == json.dumps({"a": 1})


async def test_checks_ac05_no_settings_no_checks():
    """Without the settings, a message that would fail the checks is mapped as before."""
    message = _json_message({"anything": True}, message_id="free")

    receiver, _, yielded = await _crawl_with([message])

    assert yielded == ["free"]
    receiver.dead_letter_message.assert_not_awaited()
    receiver.complete_message.assert_awaited_once_with(message)


async def test_checks_ac06_abandon_when_dead_lettering_disabled():
    """A failing message is abandoned (not dead-lettered, not completed) when dead-lettering is off."""
    message = _json_message({"severity": "high"}, message_id="m6")

    receiver, executor, yielded = await _crawl_with(
        [message], required_fields=["incident.id"], dead_letter_invalid_messages=False
    )

    assert yielded == []
    receiver.abandon_message.assert_awaited_once_with(message)
    receiver.dead_letter_message.assert_not_awaited()
    receiver.complete_message.assert_not_awaited()
    assert executor._pending == {}


async def test_checks_ac09_no_values_in_description_or_logs(caplog):
    """Neither the description nor any log record carries values from the message body."""
    caplog.set_level(logging.DEBUG)
    message = _json_message(
        {"incident": {"name": _SENTINEL}, "note": _SENTINEL + "-note", "severity": ""},
        message_id="m9",
    )

    receiver, _, _ = await _crawl_with(
        [message], required_fields=["incident.id", "severity"], debug_mode=True
    )

    description = _dead_letter_call(receiver).kwargs["error_description"]
    assert "incident.id" in description and "severity" in description
    assert _SENTINEL not in description
    assert any("invalid message" in record.getMessage() for record in caplog.records)
    for record in caplog.records:
        assert _SENTINEL not in record.getMessage()
        assert _SENTINEL not in str(record.args)
    assert _SENTINEL not in caplog.text


async def test_checks_ac10_description_is_bounded():
    """At most 10 failures are listed with the omitted count, and the text never exceeds 4,096 characters."""
    many = [f"field{i:02d}" for i in range(50)]
    receiver, _, _ = await _crawl_with([_json_message({}, message_id="many")], required_fields=many)

    description = _dead_letter_call(receiver).kwargs["error_description"]
    assert description.count("missing or empty:") == 10
    assert description.endswith("(+40 more)")
    assert "field00" in description and "field09" in description and "field10" not in description
    assert len(description) <= 4096

    long_paths = [f"{'x' * 600}{i}" for i in range(20)]
    receiver, _, _ = await _crawl_with([_json_message({}, message_id="long")], required_fields=long_paths)

    description = _dead_letter_call(receiver).kwargs["error_description"]
    assert len(description) == 4096
    assert description.endswith("... (+10 more)")

    # No omitted entries: only the joined entries are cut, and the text still ends with "..."
    five_long = [f"{'y' * 1000}{i}" for i in range(5)]
    receiver, _, _ = await _crawl_with([_json_message({}, message_id="cut")], required_fields=five_long)

    description = _dead_letter_call(receiver).kwargs["error_description"]
    assert len(description) == 4096
    assert description.endswith("...")
    assert "more)" not in description


async def test_checks_ac11_non_json_body_fails_checks():
    """With checks configured, a body that is not JSON is dead-lettered as ContentValidationFailed."""
    message = FakeMessage("plain text " + _SENTINEL, message_id="t")

    receiver, _, yielded = await _crawl_with([message], required_fields=["a"])

    assert yielded == []
    _, kwargs = _dead_letter_call(receiver)
    assert kwargs["reason"] == "ContentValidationFailed"
    assert "not a JSON document" in kwargs["error_description"]
    assert _SENTINEL not in kwargs["error_description"]


async def test_checks_ac11_require_json_body_keeps_invalid_message():
    """require_json_body keeps precedence: the existing InvalidMessage reason applies."""
    message = FakeMessage("plain text", message_id="t")

    receiver, _, yielded = await _crawl_with([message], required_fields=["a"], require_json_body=True)

    assert yielded == []
    _, kwargs = _dead_letter_call(receiver)
    assert kwargs["reason"] == "InvalidMessage"
    assert kwargs["error_description"] == "Message body is not valid JSON"


async def test_checks_ac11_invalid_utf8_keeps_invalid_message():
    """A body that is not valid UTF-8 keeps the existing InvalidMessage handling with checks configured."""
    message = FakeMessage(b"\xff\xfe", message_id="u")

    receiver, _, yielded = await _crawl_with([message], required_fields=["a"])

    assert yielded == []
    _, kwargs = _dead_letter_call(receiver)
    assert kwargs["reason"] == "InvalidMessage"
    assert kwargs["error_description"] == "Message body is not valid UTF-8 text"


async def test_checks_ac12_peek_skips_failing_message():
    """A peeked message that fails the checks is skipped; nothing is received or settled."""
    failing = _json_message({"b": 1}, message_id="bad")
    passing = _json_message({"a": 1}, message_id="ok")
    receiver = _make_receiver(peeked=[failing, passing])
    executor = _make_executor(receiver, batch_size=5, required_fields=["a"])

    contents = await executor.process_input([], MagicMock())

    assert [c.id.unique_id for c in contents] == ["ok"]
    receiver.peek_messages.assert_awaited_once_with(max_message_count=5)
    receiver.receive_messages.assert_not_awaited()
    receiver.complete_message.assert_not_awaited()
    receiver.abandon_message.assert_not_awaited()
    receiver.dead_letter_message.assert_not_awaited()
    receiver.close.assert_awaited_once()
    executor.connector.cleanup.assert_awaited_once()


# ---------------------------------------------------------------------------
# Content checks: JSON schema
# ---------------------------------------------------------------------------

_ENUM_SCHEMA = {
    "type": "object",
    "properties": {"severity": {"enum": ["level-alpha", "level-beta"]}},
}


async def test_checks_ac03_schema_violation_is_dead_lettered():
    """A schema violation is dead-lettered with message and schema locations, without values."""
    message = _json_message({"severity": "level-" + _SENTINEL, "other": _SENTINEL}, message_id="s1")

    receiver, _, yielded = await _crawl_with([message], json_schema=_ENUM_SCHEMA)

    assert yielded == []
    args, kwargs = _dead_letter_call(receiver)
    assert args == (message,)
    assert kwargs["reason"] == "ContentValidationFailed"
    description = kwargs["error_description"]
    assert "/severity" in description
    assert "#/properties/severity/enum" in description
    assert _SENTINEL not in description
    assert "level-alpha" not in description and "level-beta" not in description
    receiver.complete_message.assert_not_awaited()
    receiver.abandon_message.assert_not_awaited()


async def test_checks_ac03_schema_required_names_missing_property():
    """A schema `required` failure reports the missing property as a location, at any depth."""
    nested = _json_message({"incident": {}, "severity": "high"}, message_id="n")
    root = _json_message({"incident": {"id": "i-1"}}, message_id="r")

    receiver, _, yielded = await _crawl_with([nested, root], json_schema=_EVENT_SCHEMA)

    assert yielded == []
    by_message = {call.args[0]: call.kwargs for call in receiver.dead_letter_message.await_args_list}
    assert by_message[nested]["reason"] == "ContentValidationFailed"
    assert "/incident/id [#/properties/incident/required]" in by_message[nested]["error_description"]
    assert "/severity [#/required]" in by_message[root]["error_description"]


async def test_checks_ac03_required_fields_are_listed_before_schema_failures():
    """When both settings fail, one dead-letter lists the required fields first, then schema failures."""
    message = _json_message({"incident": {}}, message_id="both")

    receiver, _, _ = await _crawl_with(
        [message], required_fields=["severity"], json_schema=_EVENT_SCHEMA
    )

    description = _dead_letter_call(receiver).kwargs["error_description"]
    assert description.startswith("Content validation failed: missing or empty: severity; ")
    assert description.index("missing or empty: severity") < description.index("/incident/id [")
    assert description.index("/incident/id [") < description.index("/severity [#/required]")


async def test_checks_ac03_local_ref_schema_validates_messages():
    """A schema with a local $ref validates at run time without any remote lookup."""
    schema = {
        "type": "object",
        "properties": {"a": {"$ref": "#/$defs/text"}},
        "$defs": {"text": {"type": "string"}},
    }
    bad = _json_message({"a": 1}, message_id="bad")
    good = _json_message({"a": "x"}, message_id="good")

    receiver, _, yielded = await _crawl_with([bad, good], json_schema=json.dumps(schema))

    assert yielded == ["good"]
    args, kwargs = _dead_letter_call(receiver)
    assert args == (bad,)
    assert kwargs["reason"] == "ContentValidationFailed"
    assert "/a [" in kwargs["error_description"]


async def test_checks_ac09_no_values_for_schema_failures(caplog):
    """Schema failures carry no value from the failing field or from other fields, in descriptions or logs."""
    caplog.set_level(logging.DEBUG)
    message = _json_message(
        {"severity": "level-" + _SENTINEL, "incident": {"id": _SENTINEL + "-id"}, "other": _SENTINEL + "-o"},
        message_id="v9",
    )

    receiver, _, _ = await _crawl_with(
        [message],
        required_fields=["incident.id", "owner"],
        json_schema=_ENUM_SCHEMA,
        debug_mode=True,
    )

    description = _dead_letter_call(receiver).kwargs["error_description"]
    assert "owner" in description and "/severity" in description
    assert _SENTINEL not in description
    assert any("invalid message" in record.getMessage() for record in caplog.records)
    for record in caplog.records:
        assert _SENTINEL not in record.getMessage()
        assert _SENTINEL not in str(record.args)
    assert _SENTINEL not in caplog.text


_KEY = "ZZ-KEY-SENTINEL"


@pytest.mark.parametrize(
    "schema, body, expected",
    [
        (
            {"properties": {"attributes": {"type": "object", "additionalProperties": {"type": "string"}}}},
            {"attributes": {_KEY: 5}},
            "/attributes/* [#/properties/attributes/additionalProperties/type]",
        ),
        (
            {"patternProperties": {"^x_": {"type": "string"}}},
            {"x_" + _KEY: 5},
            "/* [#/patternProperties/^x_/type]",
        ),
        ({"additionalProperties": False}, {_KEY: 1}, "/ [#/additionalProperties]"),
        ({"unevaluatedProperties": False}, {_KEY: 1}, "/ [#/unevaluatedProperties]"),
        ({"propertyNames": {"pattern": "^[a-z]+$"}}, {_KEY: 1}, "/ [#/propertyNames/pattern]"),
        (
            {"properties": {"a/b~c": {"type": "string"}}},
            {"a/b~c": 3},
            "/a~1b~0c [#/properties/a~1b~0c/type]",
        ),
        (
            {
                "properties": {
                    "list": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["id"],
                            "properties": {"n": {"type": "integer"}},
                        },
                    }
                }
            },
            {"list": [{"id": 1, "n": 1}, {"id": 2, "n": "bad"}, {"n": 3}]},
            "/list/1/n [#/properties/list/items/properties/n/type]",
        ),
    ],
    ids=[
        "additional-properties-schema",
        "pattern-properties",
        "additional-properties-false",
        "unevaluated-properties-false",
        "property-names",
        "declared-name-escaped",
        "array-index-kept",
    ],
)
async def test_checks_ac09_no_keys_in_description_or_logs(caplog, schema, body, expected):
    """Message keys the schema does not declare are masked as `*`; declared names and indexes are escaped."""
    caplog.set_level(logging.DEBUG)
    message = _json_message(body, message_id="k9")

    receiver, _, _ = await _crawl_with([message], json_schema=schema, debug_mode=True)

    description = _dead_letter_call(receiver).kwargs["error_description"]
    assert expected in description
    assert _KEY not in description
    assert _KEY.lower() not in description.lower()
    assert _KEY not in caplog.text
    for record in caplog.records:
        assert _KEY not in record.getMessage()


# ---------------------------------------------------------------------------
# Idempotent intake: the key of each message
# ---------------------------------------------------------------------------

async def test_idempotency_key_defaults_to_the_message_id():
    """Without key fields, the key is the message ID (or the sequence-number id when there is none)."""
    with_id = _json_message({"x": 1}, message_id="m-1")
    without_id = _json_message({"x": 2}, message_id=None, sequence_number=9)
    receiver = _make_receiver([[with_id, without_id], []])
    executor = _make_executor(receiver, batch_size=2)

    first, second = (await _crawl_all(executor))[0]

    assert executor.idempotency_key(first) == "message:m-1"
    assert executor.idempotency_key(second) == "message:sb-9"
    assert first.data["service_bus"]["idempotency_key"] == "message:m-1"
    assert executor.idempotency_lease_seconds == 3600
    assert executor.idempotency_retention_seconds == 604800


async def test_idempotency_key_fields_form_a_business_key():
    """Messages with new message IDs but the same key field values share a key; other values do not."""
    event = {"event": {"id": "E-1", "last_modified": "2026-01-01T00:00:00Z"}, "note": "first"}
    resent = {"event": {"id": "E-1", "last_modified": "2026-01-01T00:00:00Z"}, "note": "second"}
    changed = {"event": {"id": "E-1", "last_modified": "2026-01-02T00:00:00Z"}, "note": "third"}
    messages = [_json_message(event, message_id="a"), _json_message(resent, message_id="b"),
                _json_message(changed, message_id="c")]
    receiver = _make_receiver([messages, []])
    executor = _make_executor(
        receiver, batch_size=3, idempotency_key_fields="event.id, event.last_modified",
        idempotency_lease_seconds=120, idempotency_retention_seconds=86400,
    )

    first, second, third = (await _crawl_all(executor))[0]

    assert executor.idempotency_key(first) == executor.idempotency_key(second)
    assert executor.idempotency_key(first) == 'fields:["E-1","2026-01-01T00:00:00Z"]'
    assert executor.idempotency_key(third) != executor.idempotency_key(first)
    assert (executor.idempotency_lease_seconds, executor.idempotency_retention_seconds) == (120, 86400)


async def test_message_without_an_idempotency_key_field_is_dead_lettered():
    """A missing or empty key field fails the content checks, naming the path only."""
    message = _json_message({"event": {"id": "", "note": _SENTINEL}}, message_id="k1")

    receiver, _, yielded = await _crawl_with([message], idempotency_key_fields=["event.id"])

    assert yielded == []
    kwargs = _dead_letter_call(receiver).kwargs
    assert kwargs["reason"] == "ContentValidationFailed"
    assert "idempotency key field: event.id" in kwargs["error_description"]
    assert _SENTINEL not in kwargs["error_description"]


@pytest.mark.parametrize(
    "settings",
    [
        {"idempotency_key_fields": ["event..id"]},
        {"idempotency_key_fields": 5},
        {"idempotency_lease_seconds": 0},
        {"idempotency_retention_seconds": -1},
        {"idempotency_lease_seconds": "soon"},
        {"idempotency_retention_seconds": 1.5},
        {"idempotency_lease_seconds": True},
    ],
)
async def test_invalid_idempotency_settings_fail_init(settings):
    with pytest.raises(ValueError):
        _make_executor(_make_receiver(), **settings)


async def test_other_inputs_return_no_idempotency_key():
    """The base input executor returns no key, so other inputs keep their behavior."""
    from contentflow.executors.input_executor import InputExecutor
    from contentflow.models import Content, ContentIdentifier

    content = Content(id=ContentIdentifier(canonical_id="c", unique_id="c"), data={})
    assert InputExecutor.idempotency_key(None, content) is None


async def test_catalog_declares_idempotency_settings():
    info = ExecutorRegistry.load_default_catalog().get_executor_info("azure_service_bus_input")
    fields = info.settings_schema["idempotency_key_fields"]
    lease = info.settings_schema["idempotency_lease_seconds"]
    retention = info.settings_schema["idempotency_retention_seconds"]

    assert fields.type == "array" and fields.default is None
    assert (lease.type, lease.default) == ("integer", 3600)
    assert (retention.type, retention.default) == ("integer", 604800)
    executor = _make_executor(_make_receiver())
    assert executor.idempotency_lease_seconds == lease.default
    assert executor.idempotency_retention_seconds == retention.default