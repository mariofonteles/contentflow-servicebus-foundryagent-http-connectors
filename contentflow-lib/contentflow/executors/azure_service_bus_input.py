"""Azure Service Bus input executor for triggering pipelines from queue or topic messages."""

import json
import logging
import re
from datetime import datetime
from typing import Any, AsyncGenerator, Dict, List, NamedTuple, Optional, Set, Tuple, Union
from urllib.parse import unquote, urlparse

import referencing.jsonschema
from agent_framework import WorkflowContext
from jsonschema.exceptions import SchemaError
from jsonschema.validators import validator_for
from referencing import Registry, Specification

from .input_executor import InputExecutor
from ..connectors import AzureServiceBusConnector
from ..models import Content, ContentIdentifier, ExecutorLogEntry
from ..utils import make_safe_json

logger = logging.getLogger("contentflow.executors.azure_service_bus_input")

_SOURCE_TYPE = "azure_service_bus"
_BLOB_SOURCE_TYPE = "azure_blob"
_INVALID_MESSAGE_REASON = "InvalidMessage"
_CONTENT_VALIDATION_REASON = "ContentValidationFailed"
_MAX_LISTED_FAILURES = 10
_MAX_DESCRIPTION_LENGTH = 4096
_BLOB_HOST_PATTERN = re.compile(r"^([a-z0-9]{3,24})\.blob\.([a-z0-9][a-z0-9.-]*)$", re.IGNORECASE)


class _Rejection(NamedTuple):
    """A message that failed the content checks: dead-letter reason and a description without content."""

    reason: str
    description: str


def _escape_pointer_segment(segment: Any) -> str:
    """Escape a JSON pointer segment per RFC 6901."""
    return str(segment).replace("~", "~0").replace("/", "~1")


def _mask_instance_path(instance_path: Any, schema_path: Any) -> List[str]:
    """
    Turn a validation error's instance path into pointer segments that cannot carry message content.

    Array indexes are kept. A name is kept only when the schema declares it under `properties` at the
    matching step of the schema path; any other key (reached through additionalProperties,
    patternProperties, unevaluatedProperties, and similar) becomes `*`.
    """
    schema = list(schema_path)
    position = 0
    segments: List[str] = []

    for segment in instance_path:
        if isinstance(segment, int):
            segments.append(str(segment))
            continue

        label = "*"
        for index in range(position, len(schema)):
            keyword = schema[index]
            if keyword == "properties":
                if index + 1 < len(schema) and schema[index + 1] == segment:
                    label = segment
                position = index + 2
                break
            if keyword == "patternProperties":
                position = index + 2
                break
            if keyword in ("additionalProperties", "unevaluatedProperties"):
                position = index + 1
                break
        segments.append(label)

    return segments


def _schema_failure_entries(error: Any) -> List[Tuple[str, str]]:
    """
    (message location, schema location) pairs for one validation error.

    Built from paths only; the validator's own message is never used because it embeds values.
    """
    schema_path = list(error.absolute_schema_path)
    schema_location = "#/" + "/".join(_escape_pointer_segment(part) for part in schema_path) if schema_path else "#"
    segments = _mask_instance_path(error.absolute_path, schema_path)

    if error.validator == "required" and isinstance(error.instance, dict) and isinstance(error.validator_value, list):
        # Missing property names come from the schema, not from the message
        names = [name for name in error.validator_value if isinstance(name, str) and name not in error.instance]
        if names:
            return [
                ("/" + "/".join(_escape_pointer_segment(part) for part in segments + [name]), schema_location)
                for name in names
            ]

    return [("/" + "/".join(_escape_pointer_segment(part) for part in segments), schema_location)]


def _check_schema_references(schema: Dict[str, Any], validator_class: Any, registry: Registry) -> None:
    """
    Resolve every reference of the schema the way jsonschema does when it validates a message.

    Starts at the root resource, follows each $ref/$dynamicRef through the registry (which has no
    retrieval, so remote documents are never fetched), and walks every subschema with the base URI
    that jsonschema would use (nested $id resources, anchors, JSON pointers inside a resource).
    Raises when a reference cannot be resolved. Subschemas that no message may reach are checked too.
    """
    specification = referencing.jsonschema.specification_with(
        dialect_id=validator_class.ID_OF(validator_class.META_SCHEMA) or "urn:unknown-dialect",
        default=Specification.OPAQUE,
    )
    seen: Set[int] = set()

    def walk(node: Any, resolver: Any) -> None:
        if not isinstance(node, dict) or id(node) in seen:
            return
        seen.add(id(node))

        for keyword in ("$ref", "$dynamicRef"):
            reference = node.get(keyword)
            if isinstance(reference, str):
                resolved = resolver.lookup(reference)
                walk(resolved.contents, resolved.resolver)

        for subresource in specification.create_resource(node).subresources():
            walk(subresource.contents, resolver.in_subresource(subresource))

    walk(schema, registry.resolver_with_root(specification.create_resource(schema)))


class AzureServiceBusInputExecutor(InputExecutor):
    """
    Receive messages from an Azure Service Bus queue or topic subscription and
    turn them into content items that start a pipeline execution.

    Messages are received in peek-lock mode. The source worker completes a message
    only after the processing task for its batch is queued, and abandons it when the
    hand-off fails or the crawl ends without confirmation, so Service Bus redelivers it
    and dead-letters it after the entity's maximum delivery count. Messages that cannot
    be mapped (invalid body, missing or disallowed blob reference) are dead-lettered.

    Each message is processed once per pipeline. The executor gives every item an idempotency
    key: the message ID by default, or the values of idempotency_key_fields in the JSON body (a
    business key, for example the event id and its last-modified time). The source worker claims
    the key before it queues the processing task; a message whose key is completed, or claimed by
    a run still in progress, is completed as a duplicate and starts no execution. A run that fails
    releases its keys, so the event can be sent again. Unlike queue duplicate detection, this works
    for messages with new message IDs and beyond the detection window (see idempotency_* settings).

    Optional content checks isolate well-formed messages that do not meet the pipeline's intake
    contract. They run after the body is parsed and before the content item is created (and before
    blob reference mapping). A message that fails them is dead-lettered with reason
    "ContentValidationFailed" (or abandoned when dead_letter_invalid_messages is false). The
    description lists only failing locations (configured paths, schema-declared property names,
    array indexes, schema locations), at most 10 plus the omitted count and 4,096 characters, and
    never field values, message keys, or allowed values. A body that is not valid UTF-8 keeps the
    "InvalidMessage" reason.

    Configuration (settings dict):
        - fully_qualified_namespace (str): Namespace name, host name or endpoint (supports ${ENV_VAR})
          Required unless credential_type is "connection_string"
        - credential_type (str): "default_azure_credential" (default) or "connection_string"
        - connection_string (str): Connection string (credential_type "connection_string")
        - transport_type (str): "amqp" (default) or "amqp_over_websocket"
        - queue_name (str): Queue to receive from (exclusive with topic_name/subscription_name)
        - topic_name (str), subscription_name (str): Topic subscription to receive from
        - batch_size (int): Messages per batch and per processing task. Default: 1
        - max_results (int): Maximum messages received per crawl (0 = unlimited). Default: 100
        - max_wait_time_seconds (int): Seconds to wait for messages per receive. Default: 5
        - polling_interval_seconds (int): Seconds between crawls. Default: 10
        - parse_json_body (bool): Parse the body as JSON when possible. Default: True
        - require_json_body (bool): Dead-letter messages whose body is not valid JSON. Default: False
        - body_field (str): Content data field that holds the body. Default: "body"
        - blob_reference_field (str): Dot path in the JSON body of a blob URL or
          {container, path[, account]} object mapped to the content identifier
          (source_type "azure_blob", source_name = storage account). Default: None
        - allowed_blob_storage_account (str): Storage account blob references must name.
          Required when blob_reference_field is set. Default: None
        - dead_letter_invalid_messages (bool): Dead-letter unmappable messages and messages that fail the
          content checks (else abandon). Default: True
        - required_fields (list[str] | str): Dot paths (object keys only) in the JSON body that must exist and
          be non-empty (null, blank text, [] and {} are empty; 0 and false are present). A list or
          comma-separated text. Default: None
        - json_schema (dict | str): JSON schema the parsed body must satisfy: an object, JSON text, or
          ${ENV_VAR} holding JSON text. Checked at creation; every $ref must resolve inside the schema
          itself (remote documents are never fetched). Default: None
        - idempotency_key_fields (list[str] | str): Dot paths (object keys only) in the JSON body whose
          values form the idempotency key, as a list or comma-separated text. A message that lacks one
          fails the content checks. Default: None (the message ID is the key)
        - idempotency_lease_seconds (int): How long a claimed key blocks other messages with the same
          key while its run is in progress; after that, a run that never finished no longer blocks
          them. Default: 3600
        - idempotency_retention_seconds (int): How long a completed key is remembered. Default: 604800
          (7 days)

    Output (crawl):
        Content with id.canonical_id/unique_id = message ID (or "sb-<sequence number>"),
        data[body_field] = body, data["service_bus"] = message metadata (including idempotency_key).
    """

    def __init__(
        self,
        id: str,
        settings: Optional[Dict[str, Any]] = None,
        **kwargs
    ):
        super().__init__(id=id, settings=settings, **kwargs)

        # Source
        self.queue_name = self.get_setting("queue_name", default=None)
        self.topic_name = self.get_setting("topic_name", default=None)
        self.subscription_name = self.get_setting("subscription_name", default=None)

        has_topic = bool(self.topic_name or self.subscription_name)
        if self.queue_name and has_topic:
            raise ValueError(
                f"{self.id}: configure either queue_name or topic_name with subscription_name, not both"
            )
        if not self.queue_name and not (self.topic_name and self.subscription_name):
            raise ValueError(
                f"{self.id}: configure queue_name, or both topic_name and subscription_name"
            )

        # Receive behavior (defaults differ from the base executor)
        self.batch_size = int(self.get_setting("batch_size", default=1))
        self.max_results = int(self.get_setting("max_results", default=100))
        self.max_wait_time_seconds = float(self.get_setting("max_wait_time_seconds", default=5))
        self.polling_interval_seconds = int(self.get_setting("polling_interval_seconds", default=10))
        if self.batch_size < 1:
            raise ValueError(f"{self.id}: batch_size must be at least 1")
        if self.max_results < 0:
            raise ValueError(f"{self.id}: max_results must be 0 (unlimited) or greater")

        # Message mapping
        self.parse_json_body = bool(self.get_setting("parse_json_body", default=True))
        self.require_json_body = bool(self.get_setting("require_json_body", default=False))
        self.body_field = self.get_setting("body_field", default="body")
        self.blob_reference_field = self.get_setting("blob_reference_field", default=None)
        self.allowed_blob_storage_account = self.get_setting("allowed_blob_storage_account", default=None)
        self.dead_letter_invalid_messages = bool(self.get_setting("dead_letter_invalid_messages", default=True))
        if self.blob_reference_field and not self.allowed_blob_storage_account:
            raise ValueError(
                f"{self.id}: allowed_blob_storage_account is required when blob_reference_field is set"
            )

        # Content checks (opt-in): required fields and a JSON schema, validated when the executor is created
        self.required_fields = self._parse_required_fields(self.get_setting("required_fields", default=None))
        self._schema_validator = self._build_schema_validator(self.get_setting("json_schema", default=None))

        # Idempotent intake (always on): the key is the message ID unless business key fields are configured
        self.idempotency_key_fields = self._parse_required_fields(
            self.get_setting("idempotency_key_fields", default=None), setting="idempotency_key_fields"
        )
        self.idempotency_lease_seconds = self._positive_int_setting(
            "idempotency_lease_seconds", InputExecutor.idempotency_lease_seconds
        )
        self.idempotency_retention_seconds = self._positive_int_setting(
            "idempotency_retention_seconds", InputExecutor.idempotency_retention_seconds
        )
        self._content_checks_enabled = (
            bool(self.required_fields) or self._schema_validator is not None or bool(self.idempotency_key_fields)
        )

        # Connector (validates namespace and credential settings)
        connector_settings: Dict[str, Any] = {
            "credential_type": self.get_setting("credential_type", default="default_azure_credential"),
            "transport_type": self.get_setting("transport_type", default="amqp"),
        }
        for key in ("fully_qualified_namespace", "connection_string"):
            value = self.get_setting(key, default=None)
            if value is not None:
                connector_settings[key] = value

        self.connector = AzureServiceBusConnector(
            name=f"service_bus_input_{self.id}",
            settings=connector_settings
        )

        self._entity = self.queue_name or f"{self.topic_name}/subscriptions/{self.subscription_name}"
        self._source_name = f"{self.connector.namespace_label}/{self._entity}"

        # Per-crawl state: the receiver and the received messages waiting for the worker's hand-off result
        self._receiver = None
        self._pending: Dict[str, List[Any]] = {}

        if self.debug_mode:
            logger.debug(
                f"AzureServiceBusInputExecutor {self.id} initialized: source={self._source_name}, "
                f"batch_size={self.batch_size}, max_results={self.max_results}"
            )

    # ------------------------------------------------------------------
    # Content check settings
    # ------------------------------------------------------------------

    def _positive_int_setting(self, key: str, default: int) -> int:
        value = self.get_setting(key, default=default)
        try:
            number = int(value)
        except (TypeError, ValueError):
            number = 0
        if isinstance(value, bool) or number < 1 or (isinstance(value, float) and not value.is_integer()):
            raise ValueError(f"{self.id}: {key} must be a whole number of seconds, at least 1")
        return number

    def _parse_required_fields(self, value: Any, setting: str = "required_fields") -> List[List[str]]:
        """Parse a list or comma-separated text of dotted paths (required_fields, idempotency_key_fields)."""
        if value is None:
            return []

        message = (
            f"{self.id}: {setting} must be a list of non-empty dotted paths "
            f"(or comma-separated text), for example 'incident.id, severity'"
        )
        if isinstance(value, str):
            entries: List[Any] = value.split(",")
        elif isinstance(value, (list, tuple)):
            entries = list(value)
        else:
            raise ValueError(message)

        paths: List[List[str]] = []
        for entry in entries:
            if not isinstance(entry, str):
                raise ValueError(message)
            path = entry.strip()
            segments = path.split(".")
            if not path or any(not segment.strip() for segment in segments):
                raise ValueError(message)
            paths.append(segments)
        return paths

    def _build_schema_validator(self, value: Any):
        """
        Build the JSON schema validator from json_schema (object or JSON text).

        Errors name the executor and the setting only: they never carry the schema content.
        """
        if value is None:
            return None

        schema = value
        if isinstance(value, str):
            try:
                schema = json.loads(value)
            except ValueError:
                raise ValueError(f"{self.id}: json_schema is not valid JSON text") from None
        if not isinstance(schema, dict):
            raise ValueError(f"{self.id}: json_schema must be a JSON object")

        invalid_schema = f"{self.id}: json_schema is not a valid JSON schema"
        if not isinstance(schema.get("$schema", ""), str):
            raise ValueError(f"{invalid_schema} (rule: $schema must be a string)")

        try:
            validator_class = validator_for(schema)
            validator_class.check_schema(schema)
        except SchemaError as e:
            rule = "/".join(str(part) for part in e.schema_path) or "root"
            raise ValueError(f"{invalid_schema} (rule: {rule})") from None
        except Exception:
            raise ValueError(invalid_schema) from None

        # An empty registry has no retrieval: remote documents are never fetched. References that
        # jsonschema could not resolve while validating a message are rejected now, not per message.
        registry = Registry()
        try:
            _check_schema_references(schema, validator_class, registry)
        except Exception:
            raise ValueError(
                f"{self.id}: json_schema contains a $ref that cannot be resolved inside the schema"
            ) from None

        return validator_class(schema, registry=registry)

    # ------------------------------------------------------------------
    # Crawl and settlement
    # ------------------------------------------------------------------

    def _open_receiver(self):
        return self.connector.get_receiver(
            queue_name=self.queue_name,
            topic_name=self.topic_name,
            subscription_name=self.subscription_name,
        )

    async def crawl(
        self,
        checkpoint_timestamp: Optional[datetime] = None,
    ) -> AsyncGenerator[tuple[List[Content] | None, Optional[bool] | None], None]:
        """
        Receive messages and yield batches of Content items.

        Yields nothing when the source is empty. Each yielded batch stays locked until the
        caller reports the hand-off result with acknowledge_batch; end_crawl abandons whatever
        is still pending and releases the receiver and the connector.
        """
        await self.connector.initialize()
        self._pending = {}
        self._receiver = self._open_receiver()

        received = 0
        try:
            while True:
                if self.max_results > 0:
                    count = min(self.batch_size, self.max_results - received)
                else:
                    count = self.batch_size

                messages = await self._receiver.receive_messages(
                    max_message_count=count,
                    max_wait_time=self.max_wait_time_seconds,
                )
                if not messages:
                    break

                received += len(messages)
                batch: List[Content] = []
                for message in messages:
                    try:
                        content, problem = self._map_message(message)
                    except Exception as e:
                        content, problem = None, f"Message mapping failed: {type(e).__name__}"
                    if content is None:
                        await self._reject_message(message, problem)
                        continue
                    self._pending.setdefault(content.id.unique_id, []).append(message)
                    batch.append(content)

                if batch:
                    yield (batch, True)

                if self.max_results > 0 and received >= self.max_results:
                    break
        except Exception as e:
            logger.error(f"{self.id}: failed to receive from '{self._source_name}': {type(e).__name__}")
            raise

        # Normal end of the crawl: every yielded batch has been settled by now
        await self.end_crawl()

    async def acknowledge_batch(
        self,
        batch: List[Content],
        succeeded: bool,
        error: Optional[str] = None
    ) -> None:
        """Complete the batch's messages when handed off, abandon them when the hand-off failed."""
        if self._receiver is None:
            return

        for content in batch or []:
            if not content or not content.id:
                continue
            for message in self._pending.pop(content.id.unique_id, []):
                await self._settle(message, complete=succeeded)

    async def end_crawl(self) -> None:
        """Abandon messages still pending and release the receiver and connector. Safe to call repeatedly."""
        receiver, self._receiver = self._receiver, None
        pending, self._pending = self._pending, {}

        if receiver is not None:
            for messages in pending.values():
                for message in messages:
                    await self._settle(message, complete=False, receiver=receiver)

            try:
                await receiver.close()
            except Exception as e:
                logger.warning(f"{self.id}: failed to close receiver: {type(e).__name__}")

        try:
            await self.connector.cleanup()
        except Exception as e:
            logger.warning(f"{self.id}: failed to clean up connector: {type(e).__name__}")

    async def _settle(self, message: Any, complete: bool, receiver: Any = None) -> None:
        receiver = receiver or self._receiver
        try:
            if complete:
                await receiver.complete_message(message)
            else:
                await receiver.abandon_message(message)
        except Exception as e:
            # The lock may have expired; Service Bus redelivers the message
            logger.warning(
                f"{self.id}: could not {'complete' if complete else 'abandon'} message "
                f"{self._message_ref(message)}: {type(e).__name__}"
            )

    @staticmethod
    def _message_ref(message: Any) -> str:
        return (
            f"message_id={getattr(message, 'message_id', None)} "
            f"sequence_number={getattr(message, 'sequence_number', None)}"
        )

    async def _reject_message(self, message: Any, problem: Union[None, str, _Rejection]) -> None:
        """Dead-letter (or abandon) a message that cannot be mapped to content or fails the content checks."""
        if isinstance(problem, _Rejection):
            reason, description = problem.reason, problem.description
        else:
            reason, description = _INVALID_MESSAGE_REASON, problem or "Message could not be mapped to content"

        try:
            if self.dead_letter_invalid_messages:
                await self._receiver.dead_letter_message(
                    message,
                    reason=reason,
                    error_description=description,
                )
            else:
                await self._receiver.abandon_message(message)
        except Exception as e:
            logger.warning(
                f"{self.id}: could not settle invalid message {self._message_ref(message)}: {type(e).__name__}"
            )
            return

        logger.warning(
            f"{self.id}: invalid message {self._message_ref(message)} from '{self._source_name}': {description}"
        )

    @staticmethod
    def _problem_text(problem: Union[None, str, _Rejection]) -> Optional[str]:
        return problem.description if isinstance(problem, _Rejection) else problem

    async def process_input(
        self,
        input: Union[Content, List[Content]],
        ctx: WorkflowContext[Union[Content, List[Content]], Union[Content, List[Content]]]
    ) -> List[Content]:
        """
        Peek up to batch_size messages without receiving or settling them.

        Used when the pipeline runs in-process (for example an API test run); the input is ignored.
        """
        await self.connector.initialize()
        receiver = self._open_receiver()

        try:
            messages = await receiver.peek_messages(max_message_count=self.batch_size)

            contents: List[Content] = []
            for message in messages or []:
                try:
                    content, problem = self._map_message(message)
                except Exception as e:
                    logger.warning(
                        f"{self.id}: skipping peeked message {self._message_ref(message)}: "
                        f"mapping failed: {type(e).__name__}"
                    )
                    continue
                if content is None:
                    logger.debug(f"{self.id}: skipping peeked invalid message: {self._problem_text(problem)}")
                    continue
                content.data["service_bus"]["peeked"] = True
                contents.append(content)

            return contents
        finally:
            try:
                await receiver.close()
            except Exception as e:
                logger.warning(f"{self.id}: failed to close receiver: {type(e).__name__}")
            try:
                await self.connector.cleanup()
            except Exception as e:
                logger.warning(f"{self.id}: failed to clean up connector: {type(e).__name__}")

    # ------------------------------------------------------------------
    # Message mapping
    # ------------------------------------------------------------------

    def _map_message(self, message: Any) -> Tuple[Optional[Content], Union[None, str, _Rejection]]:
        """
        Map a Service Bus message to Content. Returns (content, None) or (None, problem).

        The problem is a text (reason InvalidMessage) or a _Rejection (content checks failed).
        """
        try:
            text = self._read_body(message)
        except UnicodeDecodeError:
            return None, "Message body is not valid UTF-8 text"

        body: Any = text
        parsed: Any = text
        is_json = False
        try:
            parsed = json.loads(text)
            is_json = True
            if self.parse_json_body:
                body = parsed
        except (ValueError, TypeError):
            if self.require_json_body:
                return None, "Message body is not valid JSON"

        if self._content_checks_enabled:
            failures = self._check_content(parsed, is_json)
            if failures:
                return None, _Rejection(_CONTENT_VALIDATION_REASON, self._describe_failures(failures))

        blob_reference: Optional[Dict[str, Optional[str]]] = None
        if self.blob_reference_field:
            blob_reference, problem = self._resolve_blob_reference(parsed)
            if blob_reference is None:
                return None, problem

        message_id = self._text(getattr(message, "message_id", None))
        sequence_number = getattr(message, "sequence_number", None)
        unique_id = message_id or f"sb-{sequence_number}"

        identifier = ContentIdentifier(
            canonical_id=unique_id,
            unique_id=unique_id,
            source_name=self._source_name,
            source_type=_SOURCE_TYPE,
        )

        metadata: Dict[str, Any] = {
            "message_id": message_id,
            "sequence_number": sequence_number,
            "correlation_id": self._text(getattr(message, "correlation_id", None)),
            "subject": self._text(getattr(message, "subject", None)),
            "content_type": self._text(getattr(message, "content_type", None)),
            "session_id": self._text(getattr(message, "session_id", None)),
            "enqueued_time_utc": self._iso(getattr(message, "enqueued_time_utc", None)),
            "delivery_count": getattr(message, "delivery_count", None),
            "application_properties": self._application_properties(message),
            "entity": self._entity,
            "source": self._source_name,
            "idempotency_key": self._key_for(unique_id, parsed),
        }

        if blob_reference is not None:
            metadata["blob_reference"] = blob_reference
            identifier.source_type = _BLOB_SOURCE_TYPE
            identifier.source_name = blob_reference["account"]
            identifier.container = blob_reference["container"]
            identifier.path = blob_reference["path"]
            identifier.filename = blob_reference["path"].rsplit("/", 1)[-1]

        content = Content(id=identifier, data={self.body_field: body, "service_bus": metadata})
        content.executor_logs.append(ExecutorLogEntry(
            executor_id=self.id,
            start_time=datetime.now(),
            end_time=datetime.now(),
            status="completed",
            details={"source": self._source_name},
            errors=[]
        ))
        return content, None

    # ------------------------------------------------------------------
    # Idempotent intake
    # ------------------------------------------------------------------

    def idempotency_key(self, content: Content) -> Optional[str]:
        """The key computed when the message was mapped (message ID, or the configured body fields)."""
        metadata = (content.data or {}).get("service_bus") if content is not None else None
        key = metadata.get("idempotency_key") if isinstance(metadata, dict) else None
        if isinstance(key, str) and key:
            return key
        unique_id = content.id.unique_id if content is not None and content.id else None
        return f"message:{unique_id}" if unique_id else None

    def _key_for(self, unique_id: str, parsed: Any) -> str:
        """message:<id>, or fields:<canonical JSON of the key field values> (checked present by the content checks)."""
        if not self.idempotency_key_fields:
            return f"message:{unique_id}"
        values = []
        for path in self.idempotency_key_fields:
            value = parsed
            for key in path:
                value = value[key]
            values.append(value)
        return "fields:" + json.dumps(values, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    # ------------------------------------------------------------------
    # Content checks
    # ------------------------------------------------------------------

    def _check_content(self, parsed: Any, is_json: bool) -> List[str]:
        """
        Check the parsed body against required_fields (and json_schema).

        Returns failure entries made of configured paths and locations only: never values or message keys.
        """
        if not is_json:
            return ["message body is not a JSON document"]

        failures = [
            f"missing or empty: {'.'.join(path)}"
            for path in self.required_fields
            if self._is_missing_or_empty(parsed, path)
        ]
        failures.extend(
            f"missing or empty idempotency key field: {'.'.join(path)}"
            for path in self.idempotency_key_fields
            if self._is_missing_or_empty(parsed, path)
        )

        if self._schema_validator is not None:
            schema_failures = set()
            for error in self._schema_validator.iter_errors(parsed):
                schema_failures.update(_schema_failure_entries(error))
            failures.extend(
                f"{location} [{schema_location}]" for location, schema_location in sorted(schema_failures)
            )

        return failures

    @staticmethod
    def _is_missing_or_empty(body: Any, path: List[str]) -> bool:
        """True when the dotted path (object keys only) is absent or holds null, blank text, [] or {}."""
        value = body
        for key in path:
            if isinstance(value, dict) and key in value:
                value = value[key]
            else:
                return True

        if value is None:
            return True
        if isinstance(value, str):
            return not value.strip()
        return isinstance(value, (list, dict)) and not value

    @staticmethod
    def _describe_failures(failures: List[str]) -> str:
        """
        Join failures into a dead-letter description: at most 10 entries, the omitted count, bounded length.

        The omitted-count suffix is built first and kept whole; only the joined entries are cut
        (with "...") so that the total never exceeds the limit.
        """
        unique = list(dict.fromkeys(failures))
        listed = unique[:_MAX_LISTED_FAILURES]
        omitted = len(unique) - len(listed)

        suffix = f" (+{omitted} more)" if omitted > 0 else ""
        entries = "Content validation failed: " + "; ".join(listed)

        room = _MAX_DESCRIPTION_LENGTH - len(suffix)
        if len(entries) > room:
            entries = entries[:room - 3] + "..."
        return entries + suffix

    @staticmethod
    def _text(value: Any) -> Optional[str]:
        if value is None:
            return None
        if isinstance(value, bytes):
            return value.decode("utf-8", errors="replace")
        return str(value)

    @staticmethod
    def _iso(value: Any) -> Optional[str]:
        return value.isoformat() if hasattr(value, "isoformat") else None

    @staticmethod
    def _application_properties(message: Any) -> Dict[str, Any]:
        properties = getattr(message, "application_properties", None)
        if not isinstance(properties, dict):
            return {}
        return make_safe_json({
            (key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)): value
            for key, value in properties.items()
        })

    @staticmethod
    def _read_body(message: Any) -> str:
        """Join the body sections of a received message and decode them as UTF-8."""
        body = getattr(message, "body", None)

        if body is None:
            return ""
        if isinstance(body, (bytes, bytearray)):
            return bytes(body).decode("utf-8")
        if isinstance(body, str):
            return body
        if isinstance(body, (dict, list)):
            return json.dumps(make_safe_json(body))

        try:
            parts = list(body)
        except TypeError:
            return str(body)

        raw = b"".join(
            part if isinstance(part, (bytes, bytearray)) else str(part).encode("utf-8")
            for part in parts
        )
        return raw.decode("utf-8")

    def _resolve_blob_reference(
        self, body: Any
    ) -> Tuple[Optional[Dict[str, Optional[str]]], Optional[str]]:
        """Read the blob reference at blob_reference_field and validate its storage account."""
        value: Any = body
        for key in self.blob_reference_field.split("."):
            if isinstance(value, dict) and key in value:
                value = value[key]
            else:
                return None, "Blob reference not found in message body"

        account: Optional[str] = None
        container: Optional[str] = None
        path: Optional[str] = None

        if isinstance(value, str):
            parsed = urlparse(value.strip())
            host_match = _BLOB_HOST_PATTERN.match(parsed.hostname or "")
            if parsed.scheme not in ("http", "https") or host_match is None:
                return None, "Blob reference URL is not a blob storage URL"
            account = host_match.group(1)
            parts = unquote(parsed.path).lstrip("/").split("/", 1)
            container = parts[0] if parts else None
            path = parts[1] if len(parts) > 1 else None
        elif isinstance(value, dict):
            container = value.get("container") or value.get("container_name")
            path = value.get("path") or value.get("blob") or value.get("blob_name")
            account = value.get("account") or value.get("storage_account")
        else:
            return None, "Blob reference must be a blob URL or an object with container and path"

        if not container or not path or not isinstance(container, str) or not isinstance(path, str) or "/" in container:
            return None, "Blob reference must include a container and a blob path"

        allowed = str(self.allowed_blob_storage_account).strip().lower()
        if account and str(account).strip().lower() != allowed:
            return None, "Blob reference storage account is not allowed"

        return {
            "account": allowed,
            "container": container,
            "path": path,
        }, None
