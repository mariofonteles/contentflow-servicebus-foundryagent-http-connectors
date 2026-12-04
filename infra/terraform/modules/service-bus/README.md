# Service Bus module (optional ContentFlow connector)

Standalone Terraform module that creates the same Azure Service Bus resources as `infra/bicep/modules/service-bus.bicep`. The ContentFlow azd deployment uses Bicep; use this module when your platform is managed with Terraform.

## What it creates

- A Service Bus namespace with local (shared key) authentication disabled, TLS 1.2, and Microsoft Entra ID access only.
- An input queue and an output queue (lock duration `PT1M`, maximum delivery count 10, dead-lettering on message expiration, and duplicate detection, on by default).
- **Azure Service Bus Data Sender** and **Azure Service Bus Data Receiver** role assignments for each principal in `data_role_principal_ids` and, when set, for `deployer_principal_id`.
- `ailz-integrated` mode only: public network access disabled, a private endpoint with a DNS zone group in the existing `privatelink.servicebus.windows.net` zone.

Zone redundancy for Premium namespaces is managed by the platform in `azurerm` 4.x (the provider has no `zone_redundant` argument), while the Bicep module sets it explicitly.

| | `basic` | `ailz-integrated` |
|---|---|---|
| Default SKU | Standard | Premium |
| Network | Public endpoint | Private endpoint, public access disabled |
| Required inputs | none beyond the common ones | `private_endpoint_subnet_id`, `private_dns_zone_id`, Premium SKU |

In `ailz-integrated` mode the module fails at plan time when the subnet or DNS zone is missing, or when the SKU is not Premium.

## Requirements

| Name | Version |
|---|---|
| Terraform | >= 1.6 |
| `hashicorp/azurerm` | ~> 4.0 |

## Usage

Basic mode:

```hcl
module "service_bus" {
  source = "./modules/service-bus"

  name                = "sb-<unique-name>"
  resource_group_name = "<resource-group>"
  location            = "<region>"
  deployment_mode     = "basic"

  data_role_principal_ids = ["<contentflow-managed-identity-principal-id>"]
}
```

AI Landing Zone integrated mode:

```hcl
module "service_bus" {
  source = "./modules/service-bus"

  name                = "sb-<unique-name>"
  resource_group_name = "<resource-group>"
  location            = "<region>"
  deployment_mode     = "ailz-integrated"

  private_endpoint_subnet_id = "<resource ID of the private endpoint subnet>"
  private_dns_zone_id        = "<resource ID of privatelink.servicebus.windows.net>"

  data_role_principal_ids = ["<contentflow-managed-identity-principal-id>"]
}
```

## Inputs

| Name | Type | Default | Description |
|---|---|---|---|
| `name` | string | required | Namespace name |
| `resource_group_name` | string | required | Resource group of the namespace and the private endpoint |
| `location` | string | required | Azure region |
| `deployment_mode` | string | required | `basic` or `ailz-integrated` |
| `sku` | string | `null` | `Standard` or `Premium`; `null` selects Standard in basic mode and Premium in ailz-integrated mode |
| `premium_capacity` | number | `1` | Premium messaging units (1, 2, 4, 8, 16); ignored for Standard |
| `input_queue_name` | string | `contentflow-input` | Queue that input pipelines read from |
| `output_queue_name` | string | `contentflow-output` | Queue that output executors publish to |
| `max_delivery_count` | number | `10` | Delivery attempts before a message is dead-lettered |
| `lock_duration` | string | `PT1M` | Message lock duration (ISO 8601) |
| `requires_duplicate_detection` | bool | `true` | Create both queues with duplicate detection. On by default; `false` turns it off. **Changing it replaces (deletes and recreates) the queues and the messages they hold**, see [Duplicate detection](#duplicate-detection-on-by-default) |
| `duplicate_detection_history_time_window` | string | `PT10M` | Duplicate detection history window, an ISO 8601 duration from 20 seconds to 7 days (for example `PT10M`, `PT30S`, `P1D`); other values are rejected by the variable validation. Prefer the normalized spelling with each unit as large as possible (`PT1M30S`, `P7D`; not `PT90S`, `PT168H`), see [Duplicate detection](#duplicate-detection-on-by-default). Used only when `requires_duplicate_detection` is `true`; while it is `false` the queues keep the provider default |
| `data_role_principal_ids` | list(string) | `[]` | Principals granted Data Sender and Data Receiver. Assignment keys are list positions, so reordering the list recreates the assignments |
| `deployer_principal_id` | string | `null` | Object ID of the user or service principal running the deployment, granted Data Sender and Data Receiver for smoke tests (no principal type is set, so users work too). Must be known at plan time, for example `data.azurerm_client_config.current.object_id` |
| `private_endpoint_subnet_id` | string | `null` | Subnet for the private endpoint (ailz-integrated) |
| `private_dns_zone_id` | string | `null` | Existing `privatelink.servicebus.windows.net` zone (ailz-integrated) |
| `tags` | map(string) | `{}` | Tags for all resources |

## Duplicate detection (on by default)

Producers retry, so the same message can arrive more than once. By default the module creates the input and output queues with duplicate detection: Service Bus discards a message whose message ID it has already seen within a time window (`duplicate_detection_history_time_window`, 10 minutes by default). To turn it off, set `requires_duplicate_detection = false`.

```hcl
module "service_bus" {
  source = "./modules/service-bus"
  # ...

  # On by default; shown here only to document the values
  requires_duplicate_detection            = true
  duplicate_detection_history_time_window = "PT10M"

  # To turn it off (for example for queues that were created without it):
  # requires_duplicate_detection = false
}
```

- **On by default.** With `true` (the default) both queues are created with duplicate detection and the window. With `false` the module sets no window, so the queues keep the provider defaults and a plan shows no change.
- **Upgrade note: queues created without detection.** If the queues already exist without duplicate detection (for example created by an earlier version of this module), set `requires_duplicate_detection = false`. Leaving the default `true` makes the plan replace both queues, because the provider treats the change as one that forces a new queue; the messages they hold are discarded.
- **Changing it replaces the queues.** Service Bus lets you set duplicate detection only when a queue is created, and the `azurerm` provider treats `requires_duplicate_detection` as a change that forces a new queue. Changing the value on an existing deployment, in either direction, deletes and recreates both queues and discards the messages they hold. Drain the queues first, or use new `input_queue_name` and `output_queue_name` values and move producers and consumers to them. The window can be changed later (in place) only on a queue created with detection enabled.
- **Producers must set the message ID to a business key for it to have effect** (for example the event identifier): detection compares message IDs only, messages without a meaningful ID are not recognized as duplicates, and two different events that share an ID are treated as duplicates.
- **Tier.** The Basic tier does not support duplicate detection; the module creates a Standard or Premium namespace, so the default works in both modes.
- **Window and throughput.** Service Bus keeps a history of message IDs for the whole window, which reduces throughput as the window grows; keep it as short as the producers' retry horizon.
- **Use the normalized window spelling.** Service Bus may report the window with each unit as large as possible (`PT10M`, `PT30S`, `PT1M30S`, `PT1H30M`, `P1D`, `P7D`; not `PT90S` or `PT168H`), and the variable validation accepts both spellings. Prefer the normalized form so that the configuration matches what the platform reports and the plan stays clean. Whether a different spelling shows as a permanent difference in the plan is to be confirmed in the integration-test session.

Background: [Duplicate detection](https://learn.microsoft.com/azure/service-bus-messaging/duplicate-detection) and [Enable duplicate message detection](https://learn.microsoft.com/azure/service-bus-messaging/enable-duplicate-detection). The azd deployment exposes the same option as `SERVICE_BUS_DUPLICATE_DETECTION` (on by default; see [infra/README.md](../../../README.md#duplicate-detection-on-by-default)).

## Content checks on the input executor (optional)

The queues this module creates are read by the `azure_service_bus_input` executor, which can isolate well-formed but incomplete messages before an execution starts. These are pipeline settings, not module inputs: `required_fields` lists dot paths in the JSON body that must exist and be non-empty, and `json_schema` is a JSON schema that the body must satisfy. A message that fails is dead-lettered with reason `ContentValidationFailed`; its dead-letter description lists failing locations only, never field values. Messages that cannot be mapped keep the reason `InvalidMessage`. Nothing changes for pipelines that do not set them. For the settings, the description format, and the limits, see [Message producers and consumers](../../../README.md#message-producers-and-consumers) in the infrastructure guide and the [connector sample](../../../../contentflow-lib/samples/45-service-bus-connector/README.md#content-checks-optional).

## Outputs

| Name | Description |
|---|---|
| `namespace_id` | Resource ID of the namespace |
| `namespace_name` | Namespace name |
| `fully_qualified_namespace` | `<name>.servicebus.windows.net` |
| `input_queue_name` | Input queue name |
| `output_queue_name` | Output queue name |
| `private_endpoint_id` | Private endpoint ID (`null` in basic mode) |
| `app_environment_variables` | Map of `SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE`, `SERVICE_BUS_INPUT_QUEUE_NAME`, `SERVICE_BUS_OUTPUT_QUEUE_NAME` |

## Wire the settings into Container Apps

Add the `app_environment_variables` map to the environment variables of the ContentFlow API and worker apps, so pipelines can use `${SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE}` and the queue names:

```hcl
# Inside the azurerm_container_app template { container { ... } } block
dynamic "env" {
  for_each = module.service_bus.app_environment_variables
  content {
    name  = env.key
    value = env.value
  }
}
```

The identity of the apps must be listed in `data_role_principal_ids`.

## Validate

```bash
terraform -chdir=infra/terraform/modules/service-bus fmt -check
terraform -chdir=infra/terraform/modules/service-bus init -backend=false
terraform -chdir=infra/terraform/modules/service-bus validate
```

`init` creates a `.terraform/` directory and a lock file; `infra/terraform/.gitignore` excludes them (the root configuration that consumes the module owns its lock file).
