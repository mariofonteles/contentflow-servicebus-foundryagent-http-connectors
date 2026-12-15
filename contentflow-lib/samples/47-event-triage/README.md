# Event Triage Sample

A **security-event triage** pipeline that composes ContentFlow's Service Bus, Foundry agent, HTTP request and template executors into one event-driven pattern:

```text
Service Bus event
  -> classifier agent (identity | mailbox | endpoint | other)
  -> conditional fan-out (conditions on the classifier's connection)
               ----> baseline branch      (always runs)       similar closed events
               +-> identity branch        (edge condition)    Graph user profile and sign-ins
               +-> mailbox branch         (edge condition)    mailbox audit in Log Analytics
               +-> endpoint branch        (edge condition)    process events in Log Analytics
  -> join (fan_in_aggregator)
  -> one evidence block (skipped sources are marked not_needed)
  -> assessment agent (ESCALATE or CLOSE, confidence, rationale, missing_evidence)
  -> deterministic confidence guard (code, not a model)
  -> Service Bus result (correlation id = event id)
```

It shows how to:

- intake events with content checks (required fields and a JSON schema) that dead-letter bad messages, and triage each event version once (`idempotency_key_fields`);
- call versioned Foundry prompt agents "as code" (`foundry_agent`), with agents that have **no tools**;
- collect evidence deterministically with `http_request` (Microsoft Graph and Log Analytics, Entra managed identity), with queries built in `template_renderer` helper steps;
- route by category with **conditions on the classifier's connection** (one conditional edge, each condition written once), then join;
- keep a rule that must always hold (no `High` confidence when evidence is missing) in code instead of in a prompt.

The Graph and Log Analytics queries are illustrative. They were not run against live services when this sample was written: adapt the tables, fields, and time windows to your environment.

## Files

| File | Purpose |
|---|---|
| `pipeline.yaml` | The pipeline (a single `pipeline:` mapping, the form the ContentFlow API and the designer's YAML view store) |
| `agents/event-classifier.yaml` | Classifier agent definition (strict output schema, no tools) |
| `agents/event-assessment.yaml` | Assessment agent definition (strict output schema, no tools) |
| `sample-event.json` | A synthetic test event (`contoso.example` names and documentation IP addresses) |

## Prerequisites

- A ContentFlow deployment with the Service Bus connector enabled (`ENABLE_SERVICE_BUS=true`, see [Service Bus connector](../../../docs/03-deployment-guide.md#service-bus-connector-optional)): an input queue and an output queue, and the ContentFlow API and worker.
- A Microsoft Foundry project with the model deployment the agent definitions name (both use `gpt-6.1-sol`, the deployment a ContentFlow environment creates; edit `model` in the definitions to match yours).
- A Log Analytics workspace with the tables the queries read (the queries tolerate a missing table, see below).
- Two ContentFlow identities: an **Author** saves the pipeline and creates the vault, and a **different** identity with the **Approver** role approves the revision (self-approval is blocked by default).
- Sign in with the Azure CLI (`az login`) for the scripts. The worker uses its managed identity.

Roles the worker identity needs (examples; grant the least that works):

| Service | Role or permission |
|---|---|
| Service Bus input queue | Azure Service Bus Data Receiver |
| Service Bus output queue | Azure Service Bus Data Sender |
| Foundry project | A role that allows invoking agents (for example Azure AI User) |
| Log Analytics workspace | Log Analytics Reader |
| Microsoft Graph | Application permissions `User.Read.All` and `AuditLog.Read.All` (sign-in logs also need the matching Microsoft Entra licensing) |

The identity that sends the test event needs Azure Service Bus Data Sender; the one that publishes agents needs a role that allows creating agent versions on the project.

### Environment variables

Every address and identifier of the pipeline comes from an environment variable on the API and worker (and in `contentflow-lib/samples/.env` for local runs).

| Variable | Meaning |
|---|---|
| `SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE` | Service Bus namespace, for example `example-namespace.servicebus.windows.net` |
| `SERVICE_BUS_INPUT_QUEUE_NAME` | Queue that receives events |
| `SERVICE_BUS_OUTPUT_QUEUE_NAME` | Queue that receives assessments |
| `FOUNDRY_PROJECT_ENDPOINT` | `https://<account>.services.ai.azure.com/api/projects/<project>` |
| `LOG_ANALYTICS_QUERY_URL` | The whole query address, `https://api.loganalytics.azure.com/v1/workspaces/<workspace-id>/query` |

`LOG_ANALYTICS_QUERY_URL` is one variable on purpose: `http_request` resolves a setting that is a **whole** `${ENV_VAR}` and rejects a placeholder inside a longer string, so `.../workspaces/${WORKSPACE_ID}/query` cannot be used. The Microsoft Graph addresses are the public `https://graph.microsoft.com/v1.0/...` endpoints and are written in the pipeline; change them for a sovereign cloud.

## 1. Publish the agents

Dry run first. It validates the definitions offline and calls no service. From the repository root:

```bash
uv run --project contentflow-lib python infra/scripts/publish_foundry_agents.py \
  --definitions contentflow-lib/samples/47-event-triage/agents --dry-run
```
Expected: `valid event-assessment (...)` and `valid event-classifier (...)`. Then publish for real:

```bash
uv run --project contentflow-lib python infra/scripts/publish_foundry_agents.py \
  --definitions contentflow-lib/samples/47-event-triage/agents \
  --project-endpoint "$FOUNDRY_PROJECT_ENDPOINT"
```

```powershell
uv run --project contentflow-lib python infra/scripts/publish_foundry_agents.py `
  --definitions contentflow-lib/samples/47-event-triage/agents `
  --project-endpoint $env:FOUNDRY_PROJECT_ENDPOINT
```

Each run prints `published <name> version <n>`. Set the printed versions as `agent_version` of the steps `classify` and `assess` in `pipeline.yaml`: the pipeline then keeps behaving the same until you choose to move it.

## 2. Save and approve the pipeline, then create a vault

1. **Save** the pipeline as an Author: in the web UI, create a pipeline, switch the builder to the YAML view, paste `pipeline.yaml` and save; or call `POST /api/pipelines/` with `{name, description, yaml}` (see the [curl and Python examples](../../../docs/09-api-reference.md#create--approve--execute--poll--fetch-the-result-curl)). The API validates the YAML when it saves it, and every change creates a new draft revision.
2. **Approve** the revision with a different identity that has the Approver role (`POST /api/pipelines/{id}/approve` with `{revision}`). With `PIPELINE_APPROVAL_REQUIRED=true` (the default) the vault processes nothing until a revision is approved, and it keeps running the approved revision when you save a new one. See [Governance: revisions, approval and execution](../../../docs/06-pipeline-authoring.md#governance-revisions-approval-and-execution).
3. **Create a vault** bound to the pipeline as an Author, in the web UI or with `POST /api/vaults/` (`{name, pipeline_id}`). See [Create the vault](../../../docs/10-worker-and-vaults.md#2-create-the-vault).

The vault drives the worker: the source worker polls the input queue, claims each event's idempotency key, queues a processing task and then completes the Service Bus message, and a processing worker runs the approved revision. Each task runs once: the processing worker keeps a task's queue message invisible while the run lasts (see [Processing workers](../../../docs/10-worker-and-vaults.md#processing-workers)).

## 3. Send a test event

```bash
uv run --project contentflow-lib python infra/scripts/send_service_bus_message.py \
  --namespace "$SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE" \
  --queue "$SERVICE_BUS_INPUT_QUEUE_NAME" \
  --file contentflow-lib/samples/47-event-triage/sample-event.json \
  --message-id EVT-20260101-0001 --correlation-id EVT-20260101-0001 --dry-run
```

`--dry-run` prints the message properties only (no body) and sends nothing. Remove it to send. Without `--namespace` the script reads `SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE`.

To see how duplicates are handled, send the same event again. **With the same `--message-id`**:

```bash
uv run --project contentflow-lib python infra/scripts/send_service_bus_message.py \
  --queue "$SERVICE_BUS_INPUT_QUEUE_NAME" \
  --file contentflow-lib/samples/47-event-triage/sample-event.json \
  --message-id EVT-20260101-0001
```

the repeated message never reaches the pipeline: the deployed queues have duplicate detection on by default (a 10-minute window), and the queue discards a message ID it has already seen before the worker sees it. **With a different message ID** (or without `--message-id`: the script then generates a new one for each send), the message reaches the worker, but its idempotency key, the event's `id` and `last_modified` (`idempotency_key_fields` of `receive`), was already triaged: the worker completes it as a duplicate, starts no execution, and the vault lists a completed execution that skipped one duplicate item. Change `last_modified` in the file (an updated event) to triage the event again.

The result arrives on the output queue as a JSON message (`decision`, `confidence`, `rationale`, `missing_evidence`), with the event id as correlation id, the decision as subject, and `event_id` and `event_severity` as application properties.

## How routing works

Routing is written **once, on the classifier's connection**. A single conditional edge from `classify` lists the first step of every branch, and each target carries the condition under which an item goes there. Each item is checked against every target and goes to **every target whose condition it meets**; a target without a condition receives every item. This is the edge, as written in `pipeline.yaml`:

```yaml
- from: classify
  to:
    - target: baseline_build_query            # no condition: every item
    - target: identity_build_filter
      condition: "data.triage.category in ['identity', 'mailbox'] and data.event.user is_not_empty"
    - target: mailbox_build_query
      condition: "data.triage.category == 'mailbox' and data.event.user is_not_empty"
    - target: endpoint_build_query
      condition: "data.triage.category == 'endpoint' and data.event.hostname is_not_empty"
  type: conditional
```

| Branch | Receives the event when (condition on the connection) | Fields it writes |
|---|---|---|
| baseline | always (no condition) | `baseline_query`, `baseline_result` |
| identity | `data.triage.category in ['identity', 'mailbox'] and data.event.user is_not_empty` | `identity_filter`, `identity_user_result`, `identity_signin_result` |
| mailbox | `data.triage.category == 'mailbox' and data.event.user is_not_empty` | `mailbox_query`, `mailbox_result` |
| endpoint | `data.triage.category == 'endpoint' and data.event.hostname is_not_empty` | `endpoint_query`, `endpoint_result` |

- **Conditions are on the connection, not on the steps.** Each condition is written once. The steps of a branch have no condition of their own: they only see the items routed to the branch. (A per-step `condition` still works and can be combined with the edge.) The edge starts at `classify`, the step after the input step, because it routes on the classifier's output.
- **Branches.** Each branch is a chain: a `template_renderer` helper that builds the Graph filter or the KQL text, then the `http_request` step(s).
- **Baseline.** The baseline target has no condition, so every event gets at least the baseline evidence. (A target marked `default: true` would receive only the items that match no condition; the sample does not use one, because the baseline must run for every event.)
- **Unknown category.** `other`, a category the pipeline does not route, an absent `data.triage` (the classifier failed: it runs with `continue_on_error: true` and `fail_pipeline_on_error: false`), or an empty category make every condition false (a missing field is never equal to, or in, anything): only the baseline runs, and the evidence block says `category: unknown`.
- **Empty lists and the join.** Every target of the conditional edge receives a list, possibly empty. The steps of a branch that received no item pass the empty list on without processing it (no query, no call), so the join still receives a message from every branch and fires once. One `join` edge (`wait_strategy: all`) goes from the last step of every branch to a `fan_in_aggregator`. The aggregator merges the routed copies by content id and keeps the first value of each top-level field, so **each branch must write its own top-level fields** (as above); two branches writing different keys of the same top-level object would lose one.
- **In the designer.** The conditions show as dashed, labelled connections that leave `classify`, and saving from the canvas keeps them. Edit a condition in the builder's YAML view.
- **Evidence block.** `build_evidence` writes one text block. A source that was not collected is `not_needed`; one that was tried and failed (`http_request` records the failure and goes on) is `unavailable (<error>)`; anything else is the collected data, cut at 3,000 characters per source.

An automated test (`contentflow-lib/tests/test_sample_event_triage.py`) runs this routing section in process, with the conditional edge taken from `pipeline.yaml` as written and local stand-ins for the HTTP calls: no network is used. See [Conditional edges](../../../docs/06-pipeline-authoring.md#conditional-edges) for the rules and the expression syntax.

### Add a new event type

Add one more branch:

1. Add the new value to `category` in both the classifier's `output_schema` (`agents/event-classifier.yaml` and the `classify` step) and its instructions, and publish a new agent version.
2. Add a helper step (`template_renderer`) and one or more lookup steps (`http_request`). They need no condition. Give every step an `output_field` of its own at the **top level** of the item.
3. Add the helper as one more target of the `classify` edge, with its condition (for example `data.triage.category == 'network' and data.event.ips is_not_empty`; `==`, `in` and `is_not_empty` are false when a field is missing, while an ordering comparison such as `>` on a missing field fails the run), add the chain edges, and add the last lookup to the `from` list of the `join` edge.
4. Add a section for the new field to `build_evidence`.
5. Extend and run the routing test (`test_sample_event_triage.py`), then save the new revision and have it approved; the vault keeps running the approved revision until then.

## Design notes

- **The agents have no tools.** They read only what the pipeline puts in their data blocks. Evidence collection is deterministic and visible in the pipeline: which sources were read, with which query, and what they returned.
- **Data, not instructions.** `foundry_agent` sends each field as a delimited data block and the agent definitions tell the model never to follow instructions inside a block. Evidence can hold text written by an attacker (command lines, mail subjects), so this matters.
- **Queries are built by templates.** `http_request` sends a field as it is, so the Graph `$filter` and the KQL are rendered by `template_renderer` steps with `output_format: text`. Quotes and backslashes of event values are escaped in the templates (KQL: `\\` and `\"`; OData: doubled single quotes). Where a table might not exist the KQL uses `union isfuzzy=true (datatable(...)[]), Table`, so a missing table doesn't fail the call: Log Analytics answers HTTP 200 with an empty result and a `PartialError` warning that names the table. The evidence block passes that response on, so the assessment agent may report the source as failed (seen in a workspace without the Sentinel and Office tables).
- **The guard is code.** `confidence_guard` is a `template_renderer`: when `assessment.missing_evidence` is not empty and the confidence is `High`, it writes `Medium`. The result does not depend on the model following the prompt. It replaces `assessment.confidence`; the rationale still explains the decision.
- **A classifier failure is not an assessment failure.** A classifier failure only narrows the evidence (baseline only). A failed assessment ends the run as failed: **no result message is sent and the message is not redelivered**. The source worker completes the Service Bus message as soon as it queues the processing task, and the processing worker treats a run that ends `failed` as final (it retries only unexpected worker errors, not a pipeline that failed). The failed run releases the event's idempotency key, so the producer can send the event again. Two ways to handle it:
  - **Alert on failed executions** (the default of this sample): the failure is visible and loud, and a downstream consumer gets no message for that event, so something must watch for the gap.
  - **Publish an "assessment unavailable" result**: set `continue_on_error: true` (and `fail_pipeline_on_error: false`) on `assess`, then add steps that run only when `assessment_run.status == 'failed'` and write a fixed assessment (for example `ESCALATE`, `Low`, with `missing_evidence: ["assessment unavailable"]`) before `publish`. Consumers always get a message, and failing safe means a human sees the event. The trade-off: the failure now looks like a normal result, so keep the `assessment_unavailable` marker visible (for example in `rationale`) and still alert on `assessment_run.status`.
- **Repeated runs give the same result message ID.** The output message ID is the input message ID (`{id.unique_id}`), so it always fits the Service Bus limit of 128 characters, and a repeated run of the same input message sends a result with the same ID, which the output queue's duplicate detection discards within its window. The event id travels as the correlation id.
- **Each event version is triaged once.** `receive` sets `idempotency_key_fields: ["id", "last_modified"]`, so the worker claims the event's id and last-modified time before it starts a run. A producer retry, a redelivery, or the same event sent again with a new message ID is completed as a duplicate and starts no execution; an updated event (a new `last_modified`) is a new key and is triaged again. Completed keys are remembered for `idempotency_retention_seconds` (7 days by default) and a failed run releases its key. Without key fields the key would be the message ID, and a resend with a new message ID would be triaged again. Both key fields are required: an event without them is dead-lettered (`ContentValidationFailed`). See [Idempotent intake and input executor hooks](../../../docs/10-worker-and-vaults.md#idempotent-intake-and-input-executor-hooks).

## Troubleshooting

| Symptom | Check |
|---|---|
| The vault processes nothing and lists `skipped` records (`has no approved revision`) | The current revision is not approved: approve it with a different identity that has the Approver role |
| `contains a '${' placeholder that is not a whole, resolvable ${ENV_VAR} value` | A variable is not set, or a placeholder is inside a longer string. `LOG_ANALYTICS_QUERY_URL` must be set as the full address |
| Messages in the dead-letter queue with reason `ContentValidationFailed` | The event misses a required field (including the key fields `id` and `last_modified`) or breaks the JSON schema in `receive`; the description lists the locations |
| Every event only has baseline evidence | The classifier failed or returned `other`: look at `triage_run` and the category |
| An evidence section says `unavailable (HTTP 403)` | The worker identity lacks the role or permission for that source |
| An event produced no result message | The run failed (look at the failed execution and `assessment_run`): failed runs are not retried and the message is not redelivered. Alert on failed executions, or add an "assessment unavailable" result (see design notes) |
| The event is processed twice | It was sent again with a different `id` or `last_modified` (a new key), or after the key's retention (7 days by default), or the first run failed (a failed run releases its key) |
| A resend of the test event never shows up | Queue duplicate detection discards a repeated message ID (10-minute window), and the worker completes an event whose `id` and `last_modified` were already triaged as a duplicate (the vault lists it as skipped): change `last_modified` to triage it again |
