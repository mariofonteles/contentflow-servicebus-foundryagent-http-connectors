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

variable "requires_duplicate_detection" {
  description = "Create the input and output queues with duplicate detection. On by default; set false to turn it off. WARNING: the platform sets this only when a queue is created, so changing it (including setting false on queues created with detection, or leaving the default on queues created without it) replaces (deletes and recreates) the queues and their messages; drain the queues or use new queue names first. Queues that were created without detection need false to stay unchanged. Producers must set the message ID to a business key for it to have effect. Not available in the Basic tier (this module deploys Standard or Premium)."
  type        = bool
  default     = true
  nullable    = false
}

variable "duplicate_detection_history_time_window" {
  description = "Duplicate detection history window as an ISO 8601 duration from 20 seconds to 7 days. Prefer the normalized form with each unit as large as possible (PT10M, PT30S, PT1H30M, P1D, P7D; not PT90S or PT168H): Service Bus may report the normalized form, and a different spelling may then show as a difference in every plan. Used only when requires_duplicate_detection is true; a longer window reduces throughput."
  type        = string
  default     = "PT10M"
  nullable    = false

  validation {
    # Total seconds of the days, hours, minutes, and seconds components; any other text fails the match and is rejected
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
    error_message = "duplicate_detection_history_time_window must be an ISO 8601 duration from 20 seconds to 7 days, for example PT10M, PT30S, or P1D."
  }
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
