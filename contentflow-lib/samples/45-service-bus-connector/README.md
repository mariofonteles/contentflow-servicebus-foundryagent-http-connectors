# Azure Service Bus Connector Sample

This sample shows how a pipeline receives messages from an Azure Service Bus queue and publishes its results to another queue.

## Features

- **Service Bus input** (`azure_service_bus_input`): receives messages from a queue or a topic subscription and maps each one to a content item
- **Service Bus output** (`azure_service_bus_output`): sends one message per content item as JSON or a CloudEvents envelope
- **Entra ID authentication**: uses the ContentFlow Azure credential, no connection string
- **Safe settlement**: in a vault, messages are completed only after the processing task is queued

## Prerequisites

- A Service Bus namespace with local (shared key) authentication disabled, and an input and an output queue. The ContentFlow deployment creates them when `ENABLE_SERVICE_BUS=true` (see [infra/README.md](../../../infra/README.md#optional-azure-service-bus-connector)); the default queue names are `contentflow-input` and `contentflow-output`.
- The identity you sign in with (Azure CLI, Visual Studio Code, or environment credentials) has **Azure Service Bus Data Sender** and **Azure Service Bus Data Receiver** on the namespace.
- Network access to the namespace (private connectivity when the namespace uses a private endpoint).
- Python dependencies of `contentflow-lib` installed (includes `azure-servicebus`).

Set these variables in `samples/.env` (or the environment):

```bash
SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE=<namespace>.servicebus.windows.net
SERVICE_BUS_INPUT_QUEUE_NAME=contentflow-input     # optional, default shown
SERVICE_BUS_OUTPUT_QUEUE_NAME=contentflow-output   # optional, default shown
```

## Configuration

See `service_bus_config.yaml` for the pipeline: `receive` (Service Bus input) → `process` (pass through) → `publish` (Service Bus output). Settings accept `${ENV_VAR}` values.

## Usage

```bash
cd contentflow-lib
python samples/45-service-bus-connector/service_bus_example.py
```

The script sends one test message to the input queue, runs the pipeline, writes `output/service_bus_result.json`, and peeks the output queue for the published message.

When the pipeline runs in-process like this, the input executor only **peeks** messages. They stay in the input queue; purge the queue when you are done, or attach the pipeline to a vault to consume them.

## Input message format

The body is JSON (or text). The executor maps the message to a content item:

| Content field | Value |
|---|---|
| `id.canonical_id`, `id.unique_id` | Message ID (or `sb-<sequence number>` when absent) |
| `id.source_type` | `azure_service_bus` (`azure_blob` when a blob reference is mapped, see below) |
| `data["body"]` | Parsed JSON body, or text (field name set by `body_field`) |
| `data["service_bus"]` | Message ID, sequence number, correlation ID, subject, content type, session ID, enqueued time, delivery count, application properties, entity, and `source` (`<namespace>/<entity>`) |

Example body:

```json
{ "event": "sample.created", "data": { "title": "Service Bus sample", "priority": "normal" } }
```

To send a large payload (claim check), store it in Blob Storage and send a reference. Set `blob_reference_field` to the dot path of the reference. `allowed_blob_storage_account` is **required** whenever `blob_reference_field` is set (the executor fails to initialize without it):

```yaml
- id: receive
  type: azure_service_bus_input
  settings:
    fully_qualified_namespace: "${SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE}"
    queue_name: "${SERVICE_BUS_INPUT_QUEUE_NAME}"
    blob_reference_field: "document.blob"
    allowed_blob_storage_account: "${AZURE_STORAGE_ACCOUNT_NAME}"
```

```json
{ "document": { "blob": { "container": "content", "path": "inbox/report.pdf" } } }
```

The reference is either an object with `container` and `path` (and an optional `account`, which must equal the allowed account) or a blob URL `https://<account>.blob.<suffix>/<container>/<path>` whose account must equal the allowed account. The executor maps it to the content identifier (`source_type: azure_blob`, `source_name` = the storage account, `container`, `path`), so an `azure_blob_content_retriever` executor later in the pipeline can fetch the file (see sample `09-blob-input`); `data["service_bus"]["source"]` keeps the `<namespace>/<entity>` origin. The ContentFlow identity needs read access (for example **Storage Blob Data Reader**) on that storage account. Any mapping error, including a missing or disallowed reference, dead-letters the message with reason `InvalidMessage`.

## Output message format

| Setting | Behavior |
|---|---|
| `message_format: json` (default) | The message body is the content item, or the value at `content_field` |
| `message_format: cloudevents` | The body is a CloudEvents 1.0 envelope (`specversion`, `id`, `source`, `type`, `subject`, `time`, `datacontenttype`, `data`); content type `application/cloudevents+json` |

The message ID defaults to `{id.unique_id}-{executor_id}`, so retries of the same item produce the same ID. `subject_template`, `correlation_id_field`, `application_properties`, `application_property_fields`, and `time_to_live_seconds` are optional. The result is recorded in the content `summary_data["service_bus_output"]` (`entity`, `message_id`, `status`, `sent_at`); a send failure is recorded with `status: "error"` and raised. The output executor releases its Service Bus connection at the end of each run and reconnects on the next one.

## Settlement behavior (vault runs)

When the pipeline is the input of an enabled vault, the source worker receives messages in peek-lock mode:

| Situation | Result |
|---|---|
| Processing task queued | Message completed |
| Creating or queuing the task fails, or the crawl ends before hand-off | Message abandoned; Service Bus redelivers it and dead-letters it after the queue's maximum delivery count |
| Message cannot be mapped (invalid JSON when required, missing or disallowed blob reference, any other mapping error) | Message dead-lettered with reason `InvalidMessage` |

Use `batch_size: 1` (the default) so each message becomes its own execution.

**Delivery is at-least-once.** If completing a message fails after the hand-off (lock lost, connection error), Service Bus redelivers it and it is processed again. Make consumers idempotent by message ID.

**Polling interval.** The worker reads `polling_interval_seconds` from the saved pipeline when it first schedules it. If the setting is absent it uses the worker's `DEFAULT_POLLING_INTERVAL_SECONDS` (60 seconds when the deployment sets it in App Configuration, as the basic-mode post-provision hook does, otherwise the code default of 300), not the catalog default, so set it explicitly. Only pipelines attached to a vault are polled, and the scheduler's check interval (`SCHEDULER_SLEEP_INTERVAL_SECONDS`, 5 seconds by default) is the lower bound.

## Key Concepts

1. **Peek-lock receive**: a message is locked while ContentFlow hands it off, never deleted before the work is queued
2. **Claim check**: large payloads stay in Blob Storage; the message carries a reference to an allowed storage account
3. **Deterministic message IDs**: duplicate output messages can be detected by consumers (delivery is at-least-once)
4. **Dead-letter queues**: monitor them for invalid or repeatedly failing messages
