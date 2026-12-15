"""
Azure Service Bus Connector Example

This example demonstrates the Service Bus input and output executors.

Steps:
1. Send one test message to the input queue with AzureServiceBusConnector
2. Run the pipeline in service_bus_config.yaml (Service Bus input -> process -> Service Bus output)
3. Peek the output queue to show the published CloudEvents message

When a pipeline runs in-process, as here, the input executor only peeks messages and
leaves them in the queue. Attach the pipeline to a vault to have the worker receive
messages and complete them after the processing task is queued.
"""

import asyncio
import json
import logging
import os
import sys
import uuid
from pathlib import Path
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from azure.servicebus import ServiceBusMessage

from samples.setup_logger import setup_logging
from contentflow.connectors import AzureServiceBusConnector
from contentflow.pipeline import PipelineExecutor

# Get the current directory
samples_dir = Path(__file__).parent.parent

# Load environment variables
load_dotenv(f'{samples_dir}/.env')

setup_logging()

logger = logging.getLogger(__name__)

# Default queue names created by the ContentFlow deployment
os.environ.setdefault("SERVICE_BUS_INPUT_QUEUE_NAME", "contentflow-input")
os.environ.setdefault("SERVICE_BUS_OUTPUT_QUEUE_NAME", "contentflow-output")


async def send_test_message(namespace: str, queue_name: str) -> str:
    """Send one JSON test message to the input queue and return its message ID."""

    message_id = f"sample-{uuid.uuid4().hex}"
    body = {
        "event": "sample.created",
        "data": {"title": "Service Bus sample", "priority": "normal"},
    }

    connector = AzureServiceBusConnector(
        name="sample_sender",
        settings={"fully_qualified_namespace": namespace},
    )

    try:
        await connector.initialize()
        await connector.send_message(
            queue_name,
            ServiceBusMessage(
                json.dumps(body),
                content_type="application/json",
                message_id=message_id,
                subject="sample.created",
                correlation_id=message_id,
            ),
        )
    finally:
        await connector.cleanup()

    print(f"  Sent message {message_id} to '{queue_name}'")
    return message_id


async def run_pipeline(message_id: str) -> None:
    """Run the pipeline and show what the output executor published."""

    config_path = Path(__file__).parent / "service_bus_config.yaml"
    executor_catalog_path = samples_dir.parent / "executor_catalog.yaml"

    async with PipelineExecutor.from_config_file(
        config_path=config_path,
        pipeline_name="service_bus_roundtrip",
        executor_catalog_path=executor_catalog_path,
    ) as pipeline_executor:

        print("\n  Pipeline loaded: receive -> process -> publish")

        # The input executor creates the content; no input is needed
        result = await pipeline_executor.execute([])

        print(f"\n  Status: {result.status}")
        print(f"  Duration: {result.duration_seconds:.2f}s")

        if result.error:
            print(f"\n  Error: {result.error}")

        items = result.content if isinstance(result.content, list) else [result.content]
        items = [item for item in items if item is not None]
        print(f"  Items processed: {len(items)}")

        for item in items:
            sent = item.summary_data.get("service_bus_output", {})
            print(
                f"    {item.id.unique_id}: {sent.get('status')} "
                f"-> {sent.get('entity')} ({sent.get('message_id')})"
            )

        if not any(item.id.unique_id == message_id for item in items):
            print(f"\n  The test message {message_id} was not among the peeked messages.")

        # Write results to output folder
        output_folder = Path(__file__).parent / "output"
        output_folder.mkdir(exist_ok=True)
        output_file = output_folder / "service_bus_result.json"
        with open(output_file, 'w', encoding='utf-8') as f:
            f.write(result.model_dump_json(indent=2))
        print(f"\n  Wrote output to {output_file}")


async def peek_output(namespace: str, queue_name: str, message_id: str) -> None:
    """Peek the output queue for the message published for the test message."""

    expected_id = f"{message_id}-publish"

    connector = AzureServiceBusConnector(
        name="sample_peeker",
        settings={"fully_qualified_namespace": namespace},
    )

    try:
        await connector.initialize()
        receiver = connector.get_receiver(queue_name=queue_name)
        try:
            messages = await receiver.peek_messages(max_message_count=50)
        finally:
            await receiver.close()
    finally:
        await connector.cleanup()

    for message in messages:
        if message.message_id == expected_id:
            print(f"\n  Published message found in '{queue_name}':")
            print(f"    message_id:   {message.message_id}")
            print(f"    content_type: {message.content_type}")
            print(f"    subject:      {message.subject}")
            print(f"    body:         {b''.join(message.body).decode('utf-8')}")
            return

    print(f"\n  Message {expected_id} not found in the first {len(messages)} messages of '{queue_name}'.")


async def main():
    """Run the example."""

    print("=" * 80)
    print("Azure Service Bus Connector Example")
    print("=" * 80)

    namespace = os.getenv("SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE")
    if not namespace:
        print("\nMissing environment variable: SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE")
        print("\nQuick setup:")
        print("export SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE=<namespace>.servicebus.windows.net")
        return

    input_queue = os.environ["SERVICE_BUS_INPUT_QUEUE_NAME"]
    output_queue = os.environ["SERVICE_BUS_OUTPUT_QUEUE_NAME"]

    print("\nEnvironment configured")
    print(f"  Namespace:    {namespace}")
    print(f"  Input queue:  {input_queue}")
    print(f"  Output queue: {output_queue}")

    print("\n1. Sending a test message")
    message_id = await send_test_message(namespace, input_queue)

    print("\n2. Running the pipeline")
    await run_pipeline(message_id)

    print("\n3. Checking the output queue")
    await peek_output(namespace, output_queue, message_id)

    print("\n" + "=" * 80)


if __name__ == "__main__":
    asyncio.run(main())
