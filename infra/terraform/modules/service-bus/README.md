# Service Bus module (optional ContentFlow connector)

Standalone Terraform module that creates the same Azure Service Bus resources as `infra/bicep/modules/service-bus.bicep`. The ContentFlow azd deployment uses Bicep; use this module when your platform is managed with Terraform.

## What it creates

- A Service Bus namespace with local (shared key) authentication disabled, TLS 1.2, and Microsoft Entra ID access only.
- An input queue and an output queue (lock duration `PT1M`, maximum delivery count 10, dead-lettering on message expiration).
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
| `data_role_principal_ids` | list(string) | `[]` | Principals granted Data Sender and Data Receiver. Assignment keys are list positions, so reordering the list recreates the assignments |
| `deployer_principal_id` | string | `null` | Object ID of the user or service principal running the deployment, granted Data Sender and Data Receiver for smoke tests (no principal type is set, so users work too). Must be known at plan time, for example `data.azurerm_client_config.current.object_id` |
| `private_endpoint_subnet_id` | string | `null` | Subnet for the private endpoint (ailz-integrated) |
| `private_dns_zone_id` | string | `null` | Existing `privatelink.servicebus.windows.net` zone (ailz-integrated) |
| `tags` | map(string) | `{}` | Tags for all resources |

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
