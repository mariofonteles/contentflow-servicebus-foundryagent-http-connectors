"""Unit tests for the Azure Service Bus connector, the input executor hooks and the catalog entries."""

import pytest

from contentflow.connectors.azure_service_bus_connector import (
    AzureServiceBusConnector,
    normalize_namespace,
)
from contentflow.executors.executor_registry import ExecutorRegistry
from contentflow.executors.input_executor import InputExecutor


# ---------------------------------------------------------------------------
# Namespace normalization, environment substitution, credential validation
# ---------------------------------------------------------------------------

NAMESPACE_FORMS = [
    "contoso",
    "contoso.servicebus.windows.net",
    "  contoso.servicebus.windows.net  ",
    "sb://contoso.servicebus.windows.net/",
    "sb://contoso.servicebus.windows.net:443/",
    "https://contoso.servicebus.windows.net/",
]


def test_namespace_normalization_and_env_substitution(monkeypatch):
    """Namespace names, host names and endpoints normalize to one host name; ${ENV} is resolved."""
    for value in NAMESPACE_FORMS:
        assert normalize_namespace(value) == "contoso.servicebus.windows.net"

        connector = AzureServiceBusConnector(name="bus", settings={"fully_qualified_namespace": value})
        assert connector.fully_qualified_namespace == "contoso.servicebus.windows.net"
        assert connector.namespace_label == "contoso.servicebus.windows.net"

        monkeypatch.setenv("SB_TEST_NAMESPACE", value)
        from_env = AzureServiceBusConnector(
            name="bus", settings={"fully_qualified_namespace": "${SB_TEST_NAMESPACE}"}
        )
        assert from_env.fully_qualified_namespace == "contoso.servicebus.windows.net"


def test_credential_validation(monkeypatch):
    """Unsupported or incomplete credential and transport settings are rejected at construction."""
    namespace = {"fully_qualified_namespace": "contoso"}

    with pytest.raises(ValueError, match="Unsupported credential type"):
        AzureServiceBusConnector(name="bus", settings={**namespace, "credential_type": "sas_key"})

    with pytest.raises(ValueError, match="Unsupported transport type"):
        AzureServiceBusConnector(name="bus", settings={**namespace, "transport_type": "tcp"})

    with pytest.raises(ValueError, match="fully_qualified_namespace"):
        AzureServiceBusConnector(name="bus", settings={})

    with pytest.raises(ValueError, match="connection_string"):
        AzureServiceBusConnector(name="bus", settings={"credential_type": "connection_string"})

    monkeypatch.delenv("SB_TEST_MISSING", raising=False)
    with pytest.raises(ValueError, match="SB_TEST_MISSING"):
        AzureServiceBusConnector(
            name="bus", settings={"fully_qualified_namespace": "${SB_TEST_MISSING}"}
        )

    with pytest.raises(ValueError):
        normalize_namespace("   ")

    secret = "Endpoint=sb://contoso.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=s3cr3t="
    connector = AzureServiceBusConnector(
        name="bus",
        settings={"credential_type": "connection_string", "connection_string": secret},
    )
    assert connector.namespace_label == "contoso.servicebus.windows.net"
    assert "s3cr3t" not in connector.namespace_label

    websocket = AzureServiceBusConnector(
        name="bus", settings={**namespace, "transport_type": "AMQP_OVER_WEBSOCKET"}
    )
    assert websocket.transport_type_name == "amqp_over_websocket"


# ---------------------------------------------------------------------------
# The InputExecutor settlement hooks do nothing by default
# ---------------------------------------------------------------------------

class _MinimalInput(InputExecutor):
    async def crawl(self, checkpoint_timestamp=None):
        yield ([], None)

    async def process_input(self, input, ctx):
        return []


@pytest.mark.asyncio
async def test_input_executor_hooks_are_noop():
    """An input executor that does not override the hooks is unaffected by them."""
    executor = _MinimalInput(id="minimal", settings={})

    assert await executor.acknowledge_batch([], True) is None
    assert await executor.acknowledge_batch([], False, "error") is None
    assert await executor.end_crawl() is None


# ---------------------------------------------------------------------------
# Catalog entries
# ---------------------------------------------------------------------------

def test_catalog_entries_load():
    """Both Service Bus executors are present in the default catalog with their categories."""
    registry = ExecutorRegistry.load_default_catalog()

    input_info = registry.get_executor_info("azure_service_bus_input")
    output_info = registry.get_executor_info("azure_service_bus_output")

    assert input_info is not None
    assert output_info is not None
    assert input_info.category == "input"
    assert output_info.category == "output"
    assert input_info.class_name == "AzureServiceBusInputExecutor"
    assert output_info.class_name == "AzureServiceBusOutputExecutor"
    assert "azure_service_bus_input" in [c.id for c in registry.get_executors_by_category("input")]
    assert "azure_service_bus_output" in [c.id for c in registry.get_executors_by_category("output")]
