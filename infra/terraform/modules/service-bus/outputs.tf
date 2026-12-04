output "namespace_id" {
  description = "Resource ID of the Service Bus namespace"
  value       = azurerm_servicebus_namespace.this.id
}

output "namespace_name" {
  description = "Name of the Service Bus namespace"
  value       = azurerm_servicebus_namespace.this.name
}

output "fully_qualified_namespace" {
  description = "Fully qualified namespace host name, for example <name>.servicebus.windows.net"
  value       = trimsuffix(trimprefix(azurerm_servicebus_namespace.this.endpoint, "https://"), ":443/")
}

output "input_queue_name" {
  description = "Name of the input queue"
  value       = azurerm_servicebus_queue.input.name
}

output "output_queue_name" {
  description = "Name of the output queue"
  value       = azurerm_servicebus_queue.output.name
}

output "private_endpoint_id" {
  description = "Resource ID of the private endpoint (null in basic mode)"
  value       = one(azurerm_private_endpoint.this[*].id)
}

output "app_environment_variables" {
  description = "Settings to set on the ContentFlow API and worker apps for pipelines that use $${ENV_VAR} substitution"
  value = {
    SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE = trimsuffix(trimprefix(azurerm_servicebus_namespace.this.endpoint, "https://"), ":443/")
    SERVICE_BUS_INPUT_QUEUE_NAME          = azurerm_servicebus_queue.input.name
    SERVICE_BUS_OUTPUT_QUEUE_NAME         = azurerm_servicebus_queue.output.name
  }
}
