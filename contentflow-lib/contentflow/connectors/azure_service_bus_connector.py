"""
Azure Service Bus connector for queue and topic messaging.

This connector provides access to Azure Service Bus so that workflows can
receive messages (queues and topic subscriptions, peek-lock mode) and send
messages (queues and topics).
"""

import asyncio
import logging
from typing import Any, Dict, Optional

from azure.servicebus import ServiceBusMessage, ServiceBusReceiveMode, TransportType
from azure.servicebus.aio import ServiceBusClient, ServiceBusReceiver, ServiceBusSender

from ..utils.credential_provider import get_azure_credential_async
from .base import ConnectorBase

logger = logging.getLogger("contentflow.lib.connectors.azure_service_bus")

_SERVICE_BUS_DOMAIN = ".servicebus.windows.net"

_CREDENTIAL_TYPES = ("default_azure_credential", "connection_string")

_TRANSPORT_TYPES = {
    "amqp": TransportType.Amqp,
    "amqp_over_websocket": TransportType.AmqpOverWebsocket,
}


def normalize_namespace(value: str) -> str:
    """Return a fully qualified Service Bus namespace host name.

    Accepts a namespace name (``contoso``), a host name
    (``contoso.servicebus.windows.net``) or an endpoint
    (``sb://contoso.servicebus.windows.net:443/``).
    """
    namespace = str(value).strip()
    for prefix in ("sb://", "https://", "http://", "amqps://", "amqp://"):
        if namespace.lower().startswith(prefix):
            namespace = namespace[len(prefix):]
            break

    namespace = namespace.split("/", 1)[0]
    namespace = namespace.split(":", 1)[0]

    if not namespace:
        raise ValueError("Service Bus namespace is empty")

    if "." not in namespace:
        namespace = f"{namespace}{_SERVICE_BUS_DOMAIN}"

    return namespace


class AzureServiceBusConnector(ConnectorBase):
    """
    Azure Service Bus connector.

    Provides async access to Azure Service Bus queues and topic subscriptions.
    Authenticates with the ContentFlow Azure credential (managed identity,
    Azure CLI or environment credentials) by default; a connection string is
    supported as an alternative.

    Configuration settings:
        - fully_qualified_namespace: Namespace name, host name or endpoint
          (supports ${ENV_VAR}). Required unless credential_type is
          'connection_string'.
        - credential_type: 'default_azure_credential' (default) or 'connection_string'
        - connection_string: Service Bus connection string (required for
          credential_type 'connection_string'; supports ${ENV_VAR})
        - transport_type: 'amqp' (default) or 'amqp_over_websocket'

    Example:
        ```python
        connector = AzureServiceBusConnector(
            name="bus",
            settings={"fully_qualified_namespace": "${SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE}"},
        )
        await connector.initialize()

        receiver = connector.get_receiver(queue_name="contentflow-input")
        await connector.send_message("contentflow-output", ServiceBusMessage("{}"))
        await connector.cleanup()
        ```
    """

    def __init__(self, name: str, settings: Dict[str, Any], **kwargs):
        super().__init__(name=name, connector_type="service_bus", settings=settings, **kwargs)

        self.credential_type = self._resolve_setting(
            "credential_type", required=False, default="default_azure_credential"
        )
        if self.credential_type not in _CREDENTIAL_TYPES:
            raise ValueError(
                f"Unsupported credential type: {self.credential_type}. "
                f"Supported types are 'default_azure_credential' and 'connection_string'."
            )

        self.transport_type_name = str(
            self._resolve_setting("transport_type", required=False, default="amqp")
        ).lower()
        if self.transport_type_name not in _TRANSPORT_TYPES:
            raise ValueError(
                f"Unsupported transport type: {self.transport_type_name}. "
                f"Supported types are 'amqp' and 'amqp_over_websocket'."
            )

        self.connection_string: Optional[str] = None
        self.fully_qualified_namespace: Optional[str] = None
        if self.credential_type == "connection_string":
            self.connection_string = self._resolve_setting("connection_string", required=True)
            # Host name only, used for identifiers and logs; the secret parts are never kept
            for part in str(self.connection_string).split(";"):
                if part.strip().lower().startswith("endpoint="):
                    self.fully_qualified_namespace = normalize_namespace(part.strip()[len("endpoint="):])
                    break
        else:
            self.fully_qualified_namespace = normalize_namespace(
                self._resolve_setting("fully_qualified_namespace", required=True)
            )

        self.client: Optional[ServiceBusClient] = None
        self.credential = None
        self._senders: Dict[str, ServiceBusSender] = {}
        self._senders_lock = asyncio.Lock()
        self._is_initialized: bool = False
        self._initialization_lock = asyncio.Lock()

    @property
    def namespace_label(self) -> str:
        """Namespace host name for logs and identifiers; never the connection string."""
        return self.fully_qualified_namespace or "service-bus"

    async def initialize(self) -> None:
        """Initialize the Service Bus client."""
        if self._is_initialized:
            return

        async with self._initialization_lock:
            if self._is_initialized:
                return

            transport_type = _TRANSPORT_TYPES[self.transport_type_name]

            if self.credential_type == "connection_string":
                self.client = ServiceBusClient.from_connection_string(
                    self.connection_string, transport_type=transport_type
                )
            else:
                self.credential = await get_azure_credential_async()
                self.client = ServiceBusClient(
                    fully_qualified_namespace=self.fully_qualified_namespace,
                    credential=self.credential,
                    transport_type=transport_type,
                )

            self._is_initialized = True
            logger.info(f"Initialized ServiceBusConnector '{self.name}' for '{self.namespace_label}'")

    def get_receiver(
        self,
        queue_name: Optional[str] = None,
        topic_name: Optional[str] = None,
        subscription_name: Optional[str] = None,
        prefetch_count: int = 0,
    ) -> ServiceBusReceiver:
        """Create a peek-lock receiver for a queue or a topic subscription.

        The connector must be initialized. The caller owns the receiver and must close it.
        """
        if not self._is_initialized or self.client is None:
            raise RuntimeError(f"ServiceBusConnector '{self.name}' is not initialized")

        if queue_name and (topic_name or subscription_name):
            raise ValueError("Specify either queue_name or topic_name with subscription_name, not both")

        if queue_name:
            return self.client.get_queue_receiver(
                queue_name=queue_name,
                receive_mode=ServiceBusReceiveMode.PEEK_LOCK,
                prefetch_count=prefetch_count,
            )

        if topic_name and subscription_name:
            return self.client.get_subscription_receiver(
                topic_name=topic_name,
                subscription_name=subscription_name,
                receive_mode=ServiceBusReceiveMode.PEEK_LOCK,
                prefetch_count=prefetch_count,
            )

        raise ValueError("Specify queue_name, or both topic_name and subscription_name")

    async def send_message(self, entity_name: str, message: ServiceBusMessage) -> None:
        """Send a message to a queue or topic using a cached sender."""
        if not self._is_initialized:
            await self.initialize()

        sender = await self._get_sender(entity_name)
        await sender.send_messages(message)

    async def _get_sender(self, entity_name: str) -> ServiceBusSender:
        async with self._senders_lock:
            sender = self._senders.get(entity_name)
            if sender is None:
                # The sender targets the entity path, which is the same for a queue or a topic
                sender = self.client.get_queue_sender(queue_name=entity_name)
                self._senders[entity_name] = sender
            return sender

    async def test_connection(self) -> bool:
        """Initialize the client and, for credential auth, request a Service Bus token."""
        try:
            if not self._is_initialized:
                await self.initialize()

            if self.credential is not None:
                await self.credential.get_token("https://servicebus.azure.net/.default")

            logger.info(f"ServiceBusConnector '{self.name}' connection test successful")
            return True

        except Exception as e:
            logger.error(f"ServiceBusConnector '{self.name}' connection test failed: {type(e).__name__}")
            raise

    async def cleanup(self) -> None:
        """Cleanup connector resources."""
        async with self._senders_lock:
            senders = list(self._senders.values())
            self._senders.clear()

        for sender in senders:
            try:
                await sender.close()
            except Exception as e:
                logger.warning(f"ServiceBusConnector '{self.name}' failed to close a sender: {type(e).__name__}")

        if self.client:
            await self.client.close()
            self.client = None

        if self.credential:
            await self.credential.close()
            self.credential = None

        self._is_initialized = False
        # Fresh locks so the connector can initialize again on a new event loop
        self._senders_lock = asyncio.Lock()
        self._initialization_lock = asyncio.Lock()
        logger.info(f"Cleaned up ServiceBusConnector '{self.name}'")
