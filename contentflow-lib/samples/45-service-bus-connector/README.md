# Azure Service Bus Connector Sample

This sample shows how a pipeline receives messages from an Azure Service Bus queue and publishes its results to another queue.

## Features

- **Service Bus input** (`azure_service_bus_input`): receives messages from a queue or a topic subscription and maps each one to a content item
- **Service Bus output** (`azure_service_bus_output`): sends one message per content item as JSON or a CloudEvents envelope
- **Entra ID authentication**: uses the ContentFlow Azure credential, no connection string
- **Safe settlement**: in a vault, messages are completed only after the processing task is queued
- **Content checks (optional)**: required fields and a JSON schema dead-letter incomplete messages at intake, without exposing their content

## Prerequisites

- A Service Bus namespace with local (shared key) authentication disabled, and an input and an output queue. The ContentFlow deployment creates them when `ENABLE_SERVICE_BUS=true` (see [Service Bus connector](../../../docs/03-deployment-guide.md#service-bus-connector-optional)); the default queue names are `contentflow-input` and `contentflow-output`.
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

### Content checks (optional)

By default every well-formed message starts an execution. To isolate messages that are well-formed but incomplete (for example an event without its identifier), declare what a message must carry:

```yaml
- id: receive
  type: azure_service_bus_input
  settings:
    fully_qualified_namespace: "${SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE}"
    queue_name: "${SERVICE_BUS_INPUT_QUEUE_NAME}"
    required_fields: ["incident.id", "severity"]   # or "incident.id, severity"
    json_schema:                                    # an object, JSON text, or "${ENV_VAR}" holding JSON text
      type: object
      properties:
        severity:
          enum: ["low", "medium", "high"]
```

| Setting | Behavior |
|---|---|
| `required_fields` | Dot paths into the JSON body (object keys only) that must exist and be non-empty. `null`, blank text, an empty list, and an empty object count as empty; `0` and `false` are present |
| `json_schema` | A JSON schema the parsed body must satisfy (the dialect it declares in `$schema`, otherwise the latest supported; `format` is not asserted). The schema is checked when the executor is created, and every `$ref` must resolve inside the schema itself (remote documents are never fetched) |

The checks run after the body is parsed and before the content item is created. A message that fails is dead-lettered with reason `ContentValidationFailed` (abandoned when `dead_letter_invalid_messages` is `false`) and starts no execution. That settlement applies to worker runs (a pipeline attached to a vault). When the pipeline runs in-process, as the script of this sample does, the executor only peeks: a failing message is skipped without being settled, so it stays in the queue and nothing is dead-lettered or abandoned. With checks configured, a body that is not JSON fails them (`require_json_body: true` keeps the reason `InvalidMessage`); a body that is not valid UTF-8 keeps `InvalidMessage`. Messages that pass, and pipelines without these settings, behave as before.

The dead-letter description lists only failing locations: required paths as configured, and for schema failures the message location and the schema location. It never contains field values, allowed values, or message keys that the schema does not declare (shown as `*`), and it is capped at 10 entries plus the number omitted, and at 4,096 characters:

```text
Content validation failed: missing or empty: incident.id; /severity [#/properties/severity/enum]
```

The executor's log records for a rejected message follow the same rule: they carry the message ID, the sequence number, and this description, never the body.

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
| Message fails the optional content checks (`required_fields`, `json_schema`, `idempotency_key_fields`) | Message dead-lettered with reason `ContentValidationFailed` (abandoned when `dead_letter_invalid_messages` is `false`) |
| Message's idempotency key already completed, or claimed by a run still in progress | Message completed as a duplicate; no execution starts (the vault lists a completed execution that skipped it) |

Use `batch_size: 1` (the default) so each message becomes its own execution.

**Each message is processed once.** Delivery is at-least-once (a completion that fails after the hand-off, a producer retry, the same event sent again), so the worker claims every message's idempotency key before the hand-off and processes each key once per pipeline. The key is the message ID; set `idempotency_key_fields` to dot paths in the JSON body (for example `["event.id", "event.last_modified"]`) to use a business key, which also catches the same event sent with a new message ID. A failed run releases its keys, so the event can be sent again; completed keys are remembered for `idempotency_retention_seconds` (7 days), and a run that never ends stops blocking its keys after `idempotency_lease_seconds` (1 hour). The claims live in the Cosmos DB container `content_idempotency` that the deployment creates. See [Delivery guarantee and processing each message once](../../../docs/10-worker-and-vaults.md#idempotent-intake-and-input-executor-hooks).

**Duplicate detection (on by default).** Producers retry, so the same message can arrive more than once. The deployed queues are created with duplicate detection: Service Bus discards a message whose message ID was already seen within a time window (10 minutes by default). `SERVICE_BUS_DUPLICATE_DETECTION=false` turns it off (accepted values `true` or `false`). It has effect only when producers set the message ID to a business key (for example the event or incident identifier). Service Bus lets you set it only when a queue is created: queues that were created without it need `SERVICE_BUS_DUPLICATE_DETECTION=false` (or must be recreated, or new queue names used), because changing it on existing queues fails provisioning with error 40000. The Basic tier does not support it, and a longer window reduces throughput. See [Duplicate detection](../../../docs/03-deployment-guide.md#service-bus-connector-optional).

**Polling interval.** The worker reads `polling_interval_seconds` from the saved pipeline when it first schedules it. If the setting is absent it uses the worker's `DEFAULT_POLLING_INTERVAL_SECONDS` (60 seconds when the deployment sets it in App Configuration, as the basic-mode post-provision hook does, otherwise the code default of 300), not the catalog default, so set it explicitly. Only pipelines attached to a vault are polled, and the scheduler's check interval (`SCHEDULER_SLEEP_INTERVAL_SECONDS`, 5 seconds by default) is the lower bound.

## Key Concepts

1. **Peek-lock receive**: a message is locked while ContentFlow hands it off, never deleted before the work is queued
2. **Claim check**: large payloads stay in Blob Storage; the message carries a reference to an allowed storage account
3. **Deterministic message IDs**: a repeated run sends the same output message ID, so consumers and the deployed queues (duplicate detection) can discard it
4. **Idempotent intake**: each input message, or each business key (`idempotency_key_fields`), is processed once per pipeline
5. **Dead-letter queues**: monitor them for invalid, incomplete (`ContentValidationFailed`), or repeatedly failing messages
