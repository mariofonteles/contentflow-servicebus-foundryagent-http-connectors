"""Azure Service Bus output executor for publishing content to a queue or topic."""

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Union

from agent_framework import WorkflowContext
from azure.servicebus import ServiceBusMessage

from .parallel_executor import ParallelExecutor
from ..connectors import AzureServiceBusConnector
from ..models import Content
from ..utils import make_safe_json

logger = logging.getLogger("contentflow.executors.azure_service_bus_output_executor")

_JSON_CONTENT_TYPE = "application/json"
_CLOUDEVENTS_CONTENT_TYPE = "application/cloudevents+json"
_TEMPLATE_PATTERN = re.compile(r"\{([^{}]+)\}")


class AzureServiceBusOutputExecutor(ParallelExecutor):
    """
    Send one Azure Service Bus message per content item to a queue or topic.

    Configuration (settings dict):
        - fully_qualified_namespace (str): Namespace name, host name or endpoint (supports ${ENV_VAR})
          Required unless credential_type is "connection_string"
        - credential_type (str): "default_azure_credential" (default) or "connection_string"
        - connection_string (str): Connection string (credential_type "connection_string")
        - transport_type (str): "amqp" (default) or "amqp_over_websocket"
        - entity_name (str): Queue or topic name to send to
          Required: True
        - message_format (str): "json" (default) or "cloudevents" (structured CloudEvents envelope)
        - content_field (str): Dot path in content.data of the value to send
          Default: None (the whole content item)
        - message_id_template (str): Message ID template, deterministic per item
          Default: "{id.unique_id}-{executor_id}"
        - subject_template (str): Message subject template. Default: None
        - correlation_id_field (str): Dot path (content data, then summary data) for the correlation ID
        - session_id_template (str): Session ID template (the entity must have sessions enabled)
        - application_properties (dict): Static application properties
        - application_property_fields (str): Comma separated dot paths added as application properties
        - time_to_live_seconds (int): Message time to live. Default: None (entity default)
        - cloudevent_type (str): CloudEvents type. Default: "contentflow.content.processed"
        - cloudevent_source (str): CloudEvents source template. Default: "/contentflow/{executor_id}"

        Templates resolve {id.unique_id}, {id.canonical_id}, {id.filename}, {executor_id}, and dot
        paths into content data and then summary data; a missing value becomes "unknown".

        Also settings from ParallelExecutor and BaseExecutor apply.

    Output:
        Content with summary_data["service_bus_output"] = {entity, message_id, status, sent_at}
        (status "error" and error on failure, which is re-raised).
    """

    def __init__(
        self,
        id: str,
        settings: Optional[Dict[str, Any]] = None,
        **kwargs
    ):
        super().__init__(id=id, settings=settings, **kwargs)

        self.entity_name = self.get_setting("entity_name", required=True)
        self.message_format = str(self.get_setting("message_format", default="json")).lower()
        if self.message_format not in ("json", "cloudevents"):
            raise ValueError(f"{self.id}: message_format must be 'json' or 'cloudevents'")

        self.content_field = self.get_setting("content_field", default=None)
        self.message_id_template = self.get_setting("message_id_template", default="{id.unique_id}-{executor_id}")
        self.subject_template = self.get_setting("subject_template", default=None)
        self.correlation_id_field = self.get_setting("correlation_id_field", default=None)
        self.session_id_template = self.get_setting("session_id_template", default=None)

        static_properties = self.get_setting("application_properties", default=None)
        if isinstance(static_properties, str):
            try:
                static_properties = json.loads(static_properties)
            except ValueError as e:
                raise ValueError(f"{self.id}: application_properties must be a JSON object") from e
        if static_properties is not None and not isinstance(static_properties, dict):
            raise ValueError(f"{self.id}: application_properties must be an object")
        self.application_properties: Dict[str, Any] = static_properties or {}

        property_fields = self.get_setting("application_property_fields", default=None)
        if isinstance(property_fields, str):
            property_fields = [f.strip() for f in property_fields.split(",") if f.strip()]
        self.application_property_fields = list(property_fields or [])

        ttl = self.get_setting("time_to_live_seconds", default=None)
        self.time_to_live_seconds = int(ttl) if ttl else None

        self.cloudevent_type = self.get_setting("cloudevent_type", default="contentflow.content.processed")
        self.cloudevent_source = self.get_setting("cloudevent_source", default="/contentflow/{executor_id}")

        connector_settings: Dict[str, Any] = {
            "credential_type": self.get_setting("credential_type", default="default_azure_credential"),
            "transport_type": self.get_setting("transport_type", default="amqp"),
        }
        for key in ("fully_qualified_namespace", "connection_string"):
            value = self.get_setting(key, default=None)
            if value is not None:
                connector_settings[key] = value

        self.connector = AzureServiceBusConnector(
            name=f"service_bus_output_{self.id}",
            settings=connector_settings
        )

        if self.debug_mode:
            logger.debug(
                f"AzureServiceBusOutputExecutor {self.id} initialized: "
                f"entity={self.entity_name}, format={self.message_format}"
            )

    # ------------------------------------------------------------------
    # Message construction
    # ------------------------------------------------------------------

    @staticmethod
    def _get_nested_value(data: Any, field_path: str) -> Any:
        value = data
        for key in field_path.split("."):
            if isinstance(value, dict) and key in value:
                value = value[key]
            else:
                return None
        return value

    def _lookup(self, content: Content, field_path: str) -> Any:
        """Resolve a dot path in the id, then the content data, then the summary data."""
        if field_path == "executor_id":
            return self.id
        if field_path.startswith("id."):
            attribute = field_path[3:]
            return getattr(content.id, attribute, None) if content.id and "." not in attribute else None

        value = self._get_nested_value(content.data, field_path)
        if value is None:
            value = self._get_nested_value(content.summary_data, field_path)
        return value

    def _format_template(self, template: str, content: Content) -> str:
        def replace(match: "re.Match[str]") -> str:
            value = self._lookup(content, match.group(1))
            return "unknown" if value is None else str(value)

        return _TEMPLATE_PATTERN.sub(replace, template)

    def _build_body(self, content: Content) -> Any:
        if self.content_field:
            body = self._get_nested_value(content.data, self.content_field)
            if body is None:
                logger.warning(
                    f"Content field '{self.content_field}' not found in content "
                    f"{content.id.canonical_id if content.id else 'unknown'}"
                )
                body = {}
        else:
            body = content.model_dump()

        return make_safe_json(body)

    def _build_application_properties(self, content: Content) -> Dict[str, Any]:
        properties: Dict[str, Any] = dict(self.application_properties)

        for field_path in self.application_property_fields:
            value = self._lookup(content, field_path)
            if value is not None:
                properties[field_path.replace(".", "_")] = value

        safe: Dict[str, Any] = {}
        for key, value in properties.items():
            if value is None:
                continue
            safe[str(key)] = value if isinstance(value, (str, int, float, bool)) else str(value)
        return safe

    def _build_message(self, content: Content) -> ServiceBusMessage:
        message_id = self._format_template(self.message_id_template, content)
        subject = self._format_template(self.subject_template, content) if self.subject_template else None
        body = self._build_body(content)

        if self.message_format == "cloudevents":
            envelope: Dict[str, Any] = {
                "specversion": "1.0",
                "id": message_id,
                "source": self._format_template(self.cloudevent_source, content),
                "type": self.cloudevent_type,
                "time": datetime.now(timezone.utc).isoformat(),
                "datacontenttype": _JSON_CONTENT_TYPE,
                "data": body,
            }
            if subject:
                envelope["subject"] = subject
            payload: Any = envelope
            content_type = _CLOUDEVENTS_CONTENT_TYPE
        else:
            payload = body
            content_type = _JSON_CONTENT_TYPE

        correlation_id = None
        if self.correlation_id_field:
            value = self._lookup(content, self.correlation_id_field)
            correlation_id = str(value) if value is not None else None

        return ServiceBusMessage(
            json.dumps(payload, ensure_ascii=False),
            content_type=content_type,
            message_id=message_id,
            subject=subject,
            correlation_id=correlation_id,
            session_id=self._format_template(self.session_id_template, content) if self.session_id_template else None,
            application_properties=self._build_application_properties(content) or None,
            time_to_live=timedelta(seconds=self.time_to_live_seconds) if self.time_to_live_seconds else None,
        )

    # ------------------------------------------------------------------
    # Processing
    # ------------------------------------------------------------------

    async def process_input(
        self,
        input: Union[Content, List[Content]],
        ctx: WorkflowContext[Union[Content, List[Content]], Union[Content, List[Content]]]
    ) -> Union[Content, List[Content]]:
        """Send the content, then release the connector; each worker task runs in its own event loop."""
        try:
            return await super().process_input(input, ctx)
        finally:
            try:
                await self.connector.cleanup()
            except Exception as e:
                logger.warning(f"{self.id}: failed to clean up connector: {type(e).__name__}")

    async def process_content_item(self, content: Content) -> Content:
        """Send the content item to Azure Service Bus."""

        if not content:
            raise ValueError("Content must be provided")

        message_id: Optional[str] = None

        try:
            message = self._build_message(content)
            message_id = message.message_id

            await self.connector.send_message(self.entity_name, message)

            content.summary_data["service_bus_output"] = {
                "entity": self.entity_name,
                "message_id": message_id,
                "status": "sent",
                "sent_at": datetime.now(timezone.utc).isoformat(),
            }

            if self.debug_mode:
                logger.debug(
                    f"Sent message {message_id} to '{self.entity_name}' for content "
                    f"{content.id.canonical_id if content.id else 'unknown'}"
                )

        except Exception as e:
            content_id = content.id.canonical_id if content.id else 'unknown'
            logger.error(f"Error sending content {content_id} to Service Bus: {type(e).__name__}")
            content.summary_data["service_bus_output"] = {
                "entity": self.entity_name,
                "message_id": message_id,
                "status": "error",
                "error": str(e),
            }

            # Re-raise the exception to be handled upstream
            raise

        return content
