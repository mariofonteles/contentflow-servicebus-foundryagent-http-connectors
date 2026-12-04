// Service Bus Module (optional connector)
// Creates a Service Bus namespace with an input and an output queue, Entra ID only access,
// data-plane RBAC, and a private endpoint (AILZ) or public endpoint (standalone).
// The private endpoint DNS zone group is registered by main.bicep (same pattern as storage, cosmos, ACR).

@description('Service Bus namespace name')
param serviceBusNamespaceName string

@description('Location for all resources')
param location string = resourceGroup().location

@description('Service Bus SKU. Premium is required for private endpoints.')
@allowed([
  'Standard'
  'Premium'
])
param skuName string

@description('Premium messaging units (ignored for Standard)')
param premiumCapacity int = 1

@description('Name of the queue ContentFlow pipelines read from')
param inputQueueName string

@description('Name of the queue ContentFlow pipelines publish to')
param outputQueueName string

@description('Maximum delivery attempts before a message is moved to the dead-letter queue')
param maxDeliveryCount int = 10

@description('Message lock duration (ISO 8601)')
param lockDuration string = 'PT1M'

@description('Create the queues with duplicate detection. On by default; set false to turn it off. Set it only when the queues are created: changing it on an existing queue, in either direction, fails the deployment (Bad Request, sub code 40000). Queues that were created without detection need false (or must be recreated or renamed). Producers must set the message ID to a business key for it to have effect. Not available in the Basic tier.')
param requiresDuplicateDetection bool = true

@description('Duplicate detection history window (ISO 8601 duration, 20 seconds to 7 days, for example PT10M). Used only when requiresDuplicateDetection is true; a longer window reduces throughput.')
param duplicateDetectionHistoryTimeWindow string = 'PT10M'

@description('Principal IDs of the ContentFlow identities that send and receive messages')
param dataRolePrincipalIds array

@description('Principal ID of the identity running the deployment (user or service principal; optional, granted send and receive for smoke tests)')
param deployerPrincipalId string = ''

@description('Enable private endpoint and disable public network access (AILZ mode)')
param enablePrivateEndpoint bool = false

@description('Subnet ID for the private endpoint (required when enablePrivateEndpoint is true)')
param privateEndpointSubnetId string = ''

@description('Tags for resources')
param tags object = {}

var isPremium = skuName == 'Premium'

// Omitted when turned off: the namespace module then sends its own defaults (false, PT10M),
// the same values as before this option existed, so queues created without detection are unchanged.
var duplicateDetectionProperties = requiresDuplicateDetection ? {
  requiresDuplicateDetection: true
  duplicateDetectionHistoryTimeWindow: duplicateDetectionHistoryTimeWindow
} : {}

var identitySenderAssignments array = [for principalId in dataRolePrincipalIds: {
  principalId: principalId
  principalType: 'ServicePrincipal'
  roleDefinitionIdOrName: 'Azure Service Bus Data Sender'
}]

var identityReceiverAssignments array = [for principalId in dataRolePrincipalIds: {
  principalId: principalId
  principalType: 'ServicePrincipal'
  roleDefinitionIdOrName: 'Azure Service Bus Data Receiver'
}]

var deployerRoleAssignments array = empty(deployerPrincipalId) ? [] : [
  {
    principalId: deployerPrincipalId
    roleDefinitionIdOrName: 'Azure Service Bus Data Sender'
  }
  {
    principalId: deployerPrincipalId
    roleDefinitionIdOrName: 'Azure Service Bus Data Receiver'
  }
]

module serviceBusNamespace 'br/public:avm/res/service-bus/namespace:0.17.1' = {
  name: '${deployment().name}.serviceBusNamespace'
  params: {
    name: serviceBusNamespaceName
    location: location
    skuObject: isPremium ? {
      name: 'Premium'
      capacity: premiumCapacity
    } : {
      name: 'Standard'
    }
    zoneRedundant: isPremium
    minimumTlsVersion: '1.2'
    disableLocalAuth: true
    authorizationRules: []
    publicNetworkAccess: enablePrivateEndpoint ? 'Disabled' : 'Enabled'
    networkRuleSets: enablePrivateEndpoint ? {
      defaultAction: 'Deny'
      publicNetworkAccess: 'Disabled'
      trustedServiceAccessEnabled: true
    } : null
    queues: [
      union({
        name: inputQueueName
        lockDuration: lockDuration
        maxDeliveryCount: maxDeliveryCount
        deadLetteringOnMessageExpiration: true
      }, duplicateDetectionProperties)
      union({
        name: outputQueueName
        lockDuration: lockDuration
        maxDeliveryCount: maxDeliveryCount
        deadLetteringOnMessageExpiration: true
      }, duplicateDetectionProperties)
    ]
    roleAssignments: concat(identitySenderAssignments, identityReceiverAssignments, deployerRoleAssignments)
    privateEndpoints: enablePrivateEndpoint ? [
      {
        name: '${serviceBusNamespaceName}-pe'
        resourceGroupResourceId: resourceGroup().id
        subnetResourceId: privateEndpointSubnetId
        service: 'namespace'
        privateLinkServiceConnectionName: '${serviceBusNamespaceName}-plsc'
      }
    ] : []
    tags: tags
  }
}

// Outputs
output name string = serviceBusNamespace.outputs.name
output resourceId string = serviceBusNamespace.outputs.resourceId
output fullyQualifiedNamespace string = replace(replace(serviceBusNamespace.outputs.serviceBusEndpoint, 'https://', ''), ':443/', '')
output privateEndpointName string = enablePrivateEndpoint ? '${serviceBusNamespaceName}-pe' : ''
output inputQueueName string = inputQueueName
output outputQueueName string = outputQueueName
