locals {
  is_private = var.deployment_mode == "ailz-integrated"
  sku        = coalesce(var.sku, local.is_private ? "Premium" : "Standard")
  is_premium = local.sku == "Premium"

  data_roles = ["Azure Service Bus Data Sender", "Azure Service Bus Data Receiver"]

  # Keys are built from list positions and role names so they are known at plan time.
  # Reordering data_role_principal_ids changes the keys and recreates the assignments.
  identity_role_assignments = {
    for pair in setproduct(range(length(var.data_role_principal_ids)), local.data_roles) :
    "${pair[0]}-${pair[1]}" => {
      principal_id   = var.data_role_principal_ids[pair[0]]
      role           = pair[1]
      principal_type = "ServicePrincipal"
    }
  }

  # The deployer can be a user or a service principal, so no principal type is set.
  deployer_role_assignments = var.deployer_principal_id == null ? {} : {
    for role in local.data_roles :
    "deployer-${role}" => {
      principal_id   = var.deployer_principal_id
      role           = role
      principal_type = null
    }
  }

  role_assignments = merge(local.identity_role_assignments, local.deployer_role_assignments)
}

resource "azurerm_servicebus_namespace" "this" {
  name                = var.name
  location            = var.location
  resource_group_name = var.resource_group_name
  sku                 = local.sku
  tags                = var.tags

  # Entra ID only: no shared access keys
  local_auth_enabled  = false
  minimum_tls_version = "1.2"

  public_network_access_enabled = !local.is_private

  # Premium-only settings; 0 / null for Standard
  capacity                     = local.is_premium ? var.premium_capacity : 0
  premium_messaging_partitions = local.is_premium ? 1 : 0

  dynamic "network_rule_set" {
    for_each = local.is_private ? [1] : []

    content {
      default_action                = "Deny"
      public_network_access_enabled = false
      trusted_services_allowed      = true
    }
  }

  lifecycle {
    precondition {
      condition     = !local.is_private || try(length(var.private_endpoint_subnet_id) > 0, false)
      error_message = "private_endpoint_subnet_id is required when deployment_mode is 'ailz-integrated'."
    }

    precondition {
      condition     = !local.is_private || try(length(var.private_dns_zone_id) > 0, false)
      error_message = "private_dns_zone_id (privatelink.servicebus.windows.net) is required when deployment_mode is 'ailz-integrated'."
    }

    precondition {
      condition     = !local.is_private || local.is_premium
      error_message = "The Premium SKU is required in 'ailz-integrated' mode because private endpoints are not available on Standard."
    }
  }
}

resource "azurerm_servicebus_queue" "input" {
  name                                 = var.input_queue_name
  namespace_id                         = azurerm_servicebus_namespace.this.id
  max_delivery_count                   = var.max_delivery_count
  lock_duration                        = var.lock_duration
  dead_lettering_on_message_expiration = true

  # Duplicate detection is set only when the queue is created: changing it replaces the queue.
  # The window stays null (provider default PT10M) while detection is turned off, so that plan shows no change.
  requires_duplicate_detection            = var.requires_duplicate_detection
  duplicate_detection_history_time_window = var.requires_duplicate_detection ? var.duplicate_detection_history_time_window : null
}

resource "azurerm_servicebus_queue" "output" {
  name                                 = var.output_queue_name
  namespace_id                         = azurerm_servicebus_namespace.this.id
  max_delivery_count                   = var.max_delivery_count
  lock_duration                        = var.lock_duration
  dead_lettering_on_message_expiration = true

  requires_duplicate_detection            = var.requires_duplicate_detection
  duplicate_detection_history_time_window = var.requires_duplicate_detection ? var.duplicate_detection_history_time_window : null
}

resource "azurerm_role_assignment" "data" {
  for_each = local.role_assignments

  scope                = azurerm_servicebus_namespace.this.id
  role_definition_name = each.value.role
  principal_id         = each.value.principal_id
  principal_type       = each.value.principal_type
}

resource "azurerm_private_endpoint" "this" {
  count = local.is_private ? 1 : 0

  name                = "${var.name}-pe"
  location            = var.location
  resource_group_name = var.resource_group_name
  subnet_id           = var.private_endpoint_subnet_id
  tags                = var.tags

  private_service_connection {
    name                           = "${var.name}-plsc"
    private_connection_resource_id = azurerm_servicebus_namespace.this.id
    subresource_names              = ["namespace"]
    is_manual_connection           = false
  }

  private_dns_zone_group {
    name                 = "default"
    private_dns_zone_ids = [var.private_dns_zone_id]
  }
}
