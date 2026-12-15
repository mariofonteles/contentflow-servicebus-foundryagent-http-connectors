"""
Microsoft Foundry project connector.

Provides access to a Microsoft Foundry project: an authenticated project client
and the OpenAI-compatible client bound to the project, used to invoke prompt
agents through the project's Responses endpoint.
"""

import logging
from typing import Any, Dict, Optional

from azure.ai.projects.aio import AIProjectClient

from ..utils.credential_provider import get_azure_credential_async
from .base import ConnectorBase

logger = logging.getLogger("contentflow.lib.connectors.foundry_project")


class FoundryProjectConnector(ConnectorBase):
    """
    Microsoft Foundry project connector.

    Authenticates only with the ContentFlow default Azure credential (Azure CLI,
    environment, or managed identity); there is no key-based option.

    Configuration settings:
        - project_endpoint: Foundry project endpoint, for example
          ``https://<account>.services.ai.azure.com/api/projects/<project>``
          (supports ${ENV_VAR})

    Example:
        ```python
        connector = FoundryProjectConnector(
            name="foundry",
            settings={"project_endpoint": "${FOUNDRY_PROJECT_ENDPOINT}"},
        )
        await connector.initialize()
        try:
            response = await connector.create_agent_response(
                agent_name="content-triage",
                agent_version="3",
                message="...",
                timeout_seconds=120,
            )
        finally:
            await connector.cleanup()
        ```
    """

    def __init__(self, name: str, settings: Dict[str, Any], **kwargs):
        super().__init__(name=name, connector_type="foundry_project", settings=settings, **kwargs)

        self.project_endpoint: str = self._resolve_setting("project_endpoint", required=True)

        self.credential: Optional[Any] = None
        self.project_client: Optional[AIProjectClient] = None
        self.openai_client: Optional[Any] = None
        self._is_initialized: bool = False

    async def initialize(self) -> None:
        """Create the credential, the project client, and the OpenAI client bound to the project."""
        if self._is_initialized:
            return

        try:
            self.credential = await get_azure_credential_async()
            self.project_client = AIProjectClient(
                endpoint=self.project_endpoint,
                credential=self.credential,
            )
            # The SDK's own retries are disabled: callers own the retry policy.
            # get_openai_client is synchronous and returns an AsyncOpenAI client.
            self.openai_client = self.project_client.get_openai_client(max_retries=0)
        except Exception:
            await self.cleanup()
            raise

        self._is_initialized = True
        logger.info(f"Initialized FoundryProjectConnector '{self.name}'")

    async def create_agent_response(
        self,
        agent_name: str,
        agent_version: Optional[str],
        message: str,
        timeout_seconds: float,
    ) -> Any:
        """
        Send one stateless request to a prompt agent through the Responses endpoint.

        The request references the agent by name and, when given, version. It carries
        no model, instructions, tools, conversation, or previous response.

        Args:
            agent_name: Name of the agent in the project
            agent_version: Agent version; ``None`` or empty lets the service pick its default
            message: Text of the single user message
            timeout_seconds: Timeout of the request in seconds

        Returns:
            The ``openai.types.responses.Response`` returned by the service
        """
        if not self._is_initialized or self.openai_client is None:
            raise RuntimeError(f"Connector '{self.name}' is not initialized; call initialize() first")

        agent_reference: Dict[str, Any] = {"type": "agent_reference", "name": agent_name}
        if agent_version:
            agent_reference["version"] = str(agent_version)

        return await self.openai_client.responses.create(
            input=[{"role": "user", "content": message}],
            extra_body={"agent_reference": agent_reference},
            timeout=timeout_seconds,
        )

    async def cleanup(self) -> None:
        """Close the OpenAI client, the project client, and the credential."""
        openai_client, self.openai_client = self.openai_client, None
        project_client, self.project_client = self.project_client, None
        credential, self.credential = self.credential, None
        self._is_initialized = False

        for resource, label in (
            (openai_client, "OpenAI client"),
            (project_client, "project client"),
            (credential, "credential"),
        ):
            if resource is None:
                continue
            try:
                await resource.close()
            except Exception as error:
                # Only the error class is logged: messages may carry request details.
                logger.warning(
                    f"Connector '{self.name}': failed to close {label} ({type(error).__name__})"
                )
