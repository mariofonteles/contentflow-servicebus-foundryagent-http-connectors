# Optional Service Bus connector: a namespace with an input and an output queue, Microsoft Entra ID only
# (no shared access keys), and the data roles of the ContentFlow identity. In private mode public network access
# is disabled; the root configuration adds the private endpoint and its DNS records with the other endpoints.

variable "name" { type = string }
variable "location" { type = string }
variable "resource_group_name" { type = string }
variable "tags" { type = map(string) }

variable "sku" {
  description = "Standard or Premium (private endpoints require Premium)"
  type        = string
  validation {
    condition     = contains(["Standard", "Premium"], var.sku)
    error_message = "sku must be Standard or Premium."
  }
}

variable "premium_capacity" {
  description = "Premium messaging units (ignored for Standard)"
  type        = number
  default     = 1
  validation {
    condition     = contains([1, 2, 4, 8, 16], var.premium_capacity)
    error_message = "premium_capacity must be one of 1, 2, 4, 8, 16."
  }
}

variable "public_network_access_enabled" { type = bool }

variable "input_queue_name" { type = string }
variable "output_queue_name" { type = string }

variable "max_delivery_count" {
  description = "Delivery attempts before a message is moved to the dead-letter queue"
  type        = number
  default     = 10
}

variable "lock_duration" {
  description = "Message lock duration (ISO 8601)"
  type        = string
  default     = "PT1M"
}

variable "requires_duplicate_detection" {
  description = "Create the queues with duplicate detection. The platform sets it only when a queue is created: changing it replaces (deletes and recreates) the queues and their messages."
  type        = bool
  default     = true
}

variable "duplicate_detection_history_time_window" {
  description = "Duplicate detection window, an ISO 8601 duration from 20 seconds to 7 days in its normalized form (PT10M, PT30S, P1D)"
  type        = string
  default     = "PT10M"
  validation {
    # Total seconds of the days, hours, minutes and seconds components; any other text fails the match
    condition = try(
      anytrue([
        for seconds in [
          sum([
            for index, unit in [86400, 3600, 60, 1] :
            tonumber(coalesce(regex("^P(?:([0-9]+)D)?(?:T(?:([0-9]+)H)?(?:([0-9]+)M)?(?:([0-9]+)S)?)?$", var.duplicate_detection_history_time_window)[index], "0")) * unit
          ])
        ] : seconds >= 20 && seconds <= 604800
      ]) && !endswith(var.duplicate_detection_history_time_window, "T"),
      false
    )
    error_message = "duplicate_detection_history_time_window must be an ISO 8601 duration from 20 seconds to 7 days, for example PT10M."
  }
}

variable "data_role_principal_ids" {
  description = "Principals granted Azure Service Bus Data Sender and Data Receiver, keyed by a static name"
  type        = map(string)
}

variable "deployer_principal_id" {
  description = "User or service principal running the deployment, granted send and receive for smoke tests (empty: none)"
  type        = string
  default     = ""
}

locals {
  is_premium = var.sku == "Premium"
  data_roles = ["Azure Service Bus Data Sender", "Azure Service Bus Data Receiver"]
  role_assignments = merge(
    {
      for pair in setproduct(keys(var.data_role_principal_ids), local.data_roles) :
      "${pair[0]}-${pair[1]}" => { principal_id = var.data_role_principal_ids[pair[0]], role = pair[1], principal_type = "ServicePrincipal" }
    },
    # The deployer can be a user or a service principal, so no principal type is set
    var.deployer_principal_id == "" ? {} : {
      for role in local.data_roles : "deployer-${role}" => { principal_id = var.deployer_principal_id, role = role, principal_type = null }
    }
  )
}

resource "azurerm_servicebus_namespace" "this" {
  name                          = var.name
  location                      = var.location
  resource_group_name           = var.resource_group_name
  sku                           = var.sku
  capacity                      = local.is_premium ? var.premium_capacity : 0
  premium_messaging_partitions  = local.is_premium ? 1 : 0
  local_auth_enabled            = false
  minimum_tls_version           = "1.2"
  public_network_access_enabled = var.public_network_access_enabled
  tags                          = var.tags

  dynamic "network_rule_set" {
    for_each = var.public_network_access_enabled ? [] : [1]
    content {
      # With public access off, Azure ignores the default action and trusted services (it stores Allow and false);
      # the same values here avoid a change on every plan, and azurerm rejects Deny without IP or VNet rules
      default_action                = "Allow"
      public_network_access_enabled = false
      trusted_services_allowed      = false
    }
  }

  lifecycle {
    precondition {
      condition     = var.public_network_access_enabled || local.is_premium
      error_message = "Private mode needs the Premium SKU (private endpoints are not available on Standard): set SERVICE_BUS_SKU to Premium or leave it empty."
    }
  }
}

resource "azurerm_servicebus_queue" "this" {
  for_each                             = { input = var.input_queue_name, output = var.output_queue_name }
  name                                 = each.value
  namespace_id                         = azurerm_servicebus_namespace.this.id
  max_delivery_count                   = var.max_delivery_count
  lock_duration                        = var.lock_duration
  dead_lettering_on_message_expiration = true
  # Set only when the queue is created; the window stays null (provider default) while detection is off
  requires_duplicate_detection            = var.requires_duplicate_detection
  duplicate_detection_history_time_window = var.requires_duplicate_detection ? var.duplicate_detection_history_time_window : null
}

resource "azurerm_role_assignment" "data" {
  for_each             = local.role_assignments
  scope                = azurerm_servicebus_namespace.this.id
  role_definition_name = each.value.role
  principal_id         = each.value.principal_id
  principal_type       = each.value.principal_type
}

output "id" { value = azurerm_servicebus_namespace.this.id }
output "name" { value = azurerm_servicebus_namespace.this.name }

output "fully_qualified_namespace" {
  description = "Host name of the namespace, for example <name>.servicebus.windows.net"
  value       = trimsuffix(trimprefix(azurerm_servicebus_namespace.this.endpoint, "https://"), ":443/")
}

output "input_queue_name" { value = azurerm_servicebus_queue.this["input"].name }
output "output_queue_name" { value = azurerm_servicebus_queue.this["output"].name }
