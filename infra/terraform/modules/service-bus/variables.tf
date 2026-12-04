variable "name" {
  description = "Service Bus namespace name"
  type        = string
}

variable "resource_group_name" {
  description = "Resource group that contains the namespace and the private endpoint"
  type        = string
}

variable "location" {
  description = "Azure region"
  type        = string
}

variable "deployment_mode" {
  description = "basic (public endpoint) or ailz-integrated (private endpoint, public network access disabled)"
  type        = string

  validation {
    condition     = contains(["basic", "ailz-integrated"], var.deployment_mode)
    error_message = "deployment_mode must be 'basic' or 'ailz-integrated'."
  }
}

variable "sku" {
  description = "Service Bus SKU. Null selects Standard in basic mode and Premium in ailz-integrated mode (private endpoints require Premium)."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition     = var.sku == null || contains(["Standard", "Premium"], coalesce(var.sku, "Standard"))
    error_message = "sku must be 'Standard' or 'Premium'."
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

variable "input_queue_name" {
  description = "Name of the queue that input pipelines read from"
  type        = string
  default     = "contentflow-input"
}

variable "output_queue_name" {
  description = "Name of the queue that output executors publish to"
  type        = string
  default     = "contentflow-output"
}

variable "max_delivery_count" {
  description = "Maximum delivery attempts before a message is moved to the dead-letter queue"
  type        = number
  default     = 10
}

variable "lock_duration" {
  description = "Message lock duration (ISO 8601)"
  type        = string
  default     = "PT1M"
}

variable "data_role_principal_ids" {
  description = "Principal IDs of managed identities or service principals granted Azure Service Bus Data Sender and Data Receiver. Assignment keys are list positions: reordering the list recreates the assignments."
  type        = list(string)
  default     = []
}

variable "deployer_principal_id" {
  description = "Object ID of the user or service principal running the deployment, granted Azure Service Bus Data Sender and Data Receiver for smoke tests. Must be known at plan time."
  type        = string
  default     = null
  nullable    = true
}

variable "private_endpoint_subnet_id" {
  description = "Subnet ID for the private endpoint (required in ailz-integrated mode)"
  type        = string
  default     = null
  nullable    = true
}

variable "private_dns_zone_id" {
  description = "Resource ID of the existing privatelink.servicebus.windows.net private DNS zone (required in ailz-integrated mode)"
  type        = string
  default     = null
  nullable    = true
}

variable "tags" {
  description = "Tags applied to all resources"
  type        = map(string)
  default     = {}
}
