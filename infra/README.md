# ContentFlow Infrastructure

This directory contains all infrastructure as code (IaC) and deployment scripts for ContentFlow on Azure.

## 🚀 Deployment Modes

ContentFlow supports **two deployment configurations** based on your infrastructure requirements:

1. [Basic deployment mode](#1️⃣-basic-mode-default---recommended-for-quick-setup-and-testing)
2. [Azure AI Landing Zone integrated deployment mode](#2️⃣-ai-landing-zone-integrated-mode-enterprise---private)

## Deployment Modes Comparison

| Feature | Basic Mode | AILZ-Integrated Mode |
|---------|-----------|---------------------|
| **Network Access** | 🌐 Public Endpoints | 🔒 Private Endpoints |
| **Internet Exposure** | Direct access | No public internet access |
| **Network Setup** | Does not use VNETs | Uses existing AI LZ VNet |
| **DNS Resolution** | Public DNS | Private DNS Zones |
| **Compliance Ready** |  N/A | ✅ Yes |
| **Enterprise Use** | Development | Production |
| **Cost** | Lower | Slightly higher (Network infra costs added) |
| **Prerequisites** | Azure subscription | Azure subscription + AI LZ |

---

## Prerequisites

Before deploying, ensure you have:

✅ **Azure Subscription** - Active Azure account with sufficient permissions  
✅ **Azure CLI** - `az` command-line tool  
✅ **Azure Developer CLI** - `azd` command-line tool  
✅ **PowerShell>=7.5 or Bash Shell** - `pwsh or bash` command-line tool  
✅ **Git** - For cloning the repository

**For AILZ-Integrated Mode:**
- Access to existing AI Landing Zone infrastructure
- Documentation of VNet and DNS zone resource IDs
- Appropriate permissions in the AI LZ resource group

**Verify tools are installed:**
```shell
az --version
azd --version
```

---

### 1️⃣ Basic Mode (Default - Recommended for quick setup and testing)

**What it does**: Deploys ContentFlow services with public endpoints using Azure Container Apps.

#### Deployment Steps

Minimal setup required:

```bash
# Step 1: Clone repository
git clone https://github.com/Azure/contentflow
cd contentflow

# Step 2: Authenticate
az login
azd auth login

# Step 3: Deploy - Select basic deployment mode when prompted
azd up

```

**That's it!** The deployment will create everything needed.

**Architecture:**
- ✅ Public endpoints for all services
- ✅ No VNet infrastructure created (uses Azure-managed networking)
- ✅ Self-contained environment
- ✅ No external dependencies
- ✅ Simplest setup process

**Best for:**
- Quick proof-of-concepts
- Development and quick testing
- Standalone environments

**What Gets Deployed:**
- Container Apps (API, Worker, Web) with public endpoints
- Public Container Registry
- Storage Account (public access)
- Cosmos DB (public access)
- App Configuration (public)
- Log Analytics & Application Insights
- Managed Identity for service authentication
- No VNet or private networking infrastructure

**Duration:** 10-15 minutes

---

### 2️⃣ AI Landing Zone Integrated Mode (Enterprise - Private)

**What it does**: Deploys ContentFlow services with private endpoints, fully integrated with existing Azure AI Landing Zone infrastructure

#### Deployment Steps

For enterprise AI Landing Zone integration, ContentFlow provides a helper script to automatically gather all required resource IDs.

##### Step 1: Setup Your AI Landing Zone

If you don't already have an AI Landing Zone, set it up using the official Azure AI Landing Zones template:

- **Repository**: [Azure AI Landing Zone on GitHub](https://github.com/Azure/AI-Landing-Zones)
- **Documentation**: Follow the setup instructions in the repository's README
- **Key resources created**:
  - Virtual Network with private subnets
  - Private DNS Zones for all services
  - Jump VM for deploying services from within the VNET
  - Log Analytics & Application Insights (optional to reuse)

##### Step 2: Gather AI LZ Resource IDs

Use the provided helper script to automatically collect all required resource IDs and automatically set azd environment variables:

**If using bash (Recommended - with auto-set):**
```bash
# Navigate to ContentFlow repository
cd contentflow/infra/scripts

# Run the helper script with --auto-set flag to automatically configure azd
./get-ailz-resources.sh --auto-set
```

**If using bash (without auto-set):**
```bash
# Navigate to ContentFlow repository
cd contentflow/infra/scripts

# Run the helper script
./get-ailz-resources.sh

# Then manually configure from the generated file
cd ../.. # Back to contentflow root
source infra/scripts/ailz-resources.env
```

**If using PowerShell:**
```pwsh
# Navigate to ContentFlow repository
cd contentflow\infra\scripts

# Run the helper script
pwsh .\get-ailz-resources.ps
```

**What the script does:**
1. ✅ Checks Azure CLI authentication
2. ✅ Asks for your AI Landing Zone resource group name
3. ✅ Discovers all required resources automatically:
   - Virtual Network ID and Subnet Names
   - Private DNS Zone IDs (blob, queue, cosmos, acr, app config, cognitive services, key vault, container apps environment)
   - JumpBox VM information (if available)
   - Log Analytics Workspace ID (optional)
   - Application Insights ID (optional)
4. ✅ Creates `ailz-resources.env` file with all resource IDs
5. ✅ If using `--auto-set`: Automatically sets all azd environment variables
6. ✅ Shows next deployment steps

**Output:**
The script generates an `ailz-resources.env` file with all resource IDs:

```shell
# Example ailz-resources.env
EXISTING_VNET_RESOURCE_ID="/subscriptions/.../virtualNetworks/my-vnet"
PRIVATE_ENDPOINT_SUBNET_NAME="pe-subnet"
CONTAINER_APPS_SUBNET_NAME="aca-env-subnet"
EXISTING_BLOB_PRIVATE_DNS_ZONE_ID="/subscriptions/.../privateDnsZones/privatelink.blob.core.windows.net"
EXISTING_QUEUE_PRIVATE_DNS_ZONE_ID="/subscriptions/.../privateDnsZones/privatelink.queue.core.windows.net"
EXISTING_COSMOS_PRIVATE_DNS_ZONE_ID="/subscriptions/.../privateDnsZones/privatelink.documents.azure.com"
JUMPBOX_VM_RESOURCE_ID="/subscriptions/.../resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/jumpbox"
JUMPBOX_VM_NAME="jumpbox"
# ... etc
```

#### Step 3: Configure ContentFlow for AILZ Integration

**If you used `--auto-set` flag:**
Your environment variables are already configured! Skip to Step 4.

**If you used the script without `--auto-set`:**
Manually load the resource IDs:

```shell
# Navigate back to project root
cd contentflow

# Authenticate with Azure
azd auth login

# Create new environment
azd env new
# Enter environment name: (e.g., 'prod-ailz')

# Set deployment mode
azd env set DEPLOYMENT_MODE ailz-integrated

# Load and set all resource IDs from the helper script output
source infra/scripts/ailz-resources.env

# Set all required variables (the script output will contain these values)
azd env set EXISTING_VNET_RESOURCE_ID "$EXISTING_VNET_RESOURCE_ID"
azd env set PRIVATE_ENDPOINT_SUBNET_NAME "$PRIVATE_ENDPOINT_SUBNET_NAME"
azd env set CONTAINER_APPS_SUBNET_NAME "$CONTAINER_APPS_SUBNET_NAME"
azd env set EXISTING_BLOB_PRIVATE_DNS_ZONE_ID "$EXISTING_BLOB_PRIVATE_DNS_ZONE_ID"
azd env set EXISTING_COSMOS_PRIVATE_DNS_ZONE_ID "$EXISTING_COSMOS_PRIVATE_DNS_ZONE_ID"
azd env set EXISTING_ACR_PRIVATE_DNS_ZONE_ID "$EXISTING_ACR_PRIVATE_DNS_ZONE_ID"
azd env set EXISTING_APP_CONFIG_PRIVATE_DNS_ZONE_ID "$EXISTING_APP_CONFIG_PRIVATE_DNS_ZONE_ID"
azd env set EXISTING_COGNITIVE_SERVICES_PRIVATE_DNS_ZONE_ID "$EXISTING_COGNITIVE_SERVICES_PRIVATE_DNS_ZONE_ID"
azd env set EXISTING_CONTAINER_APPS_ENV_PRIVATE_DNS_ZONE_ID "$EXISTING_CONTAINER_APPS_ENV_PRIVATE_DNS_ZONE_ID"

# Optional: Set existing Log Analytics and Application Insights IDs
# (ContentFlow will create new ones if not provided)
# azd env set EXISTING_LOG_ANALYTICS_WORKSPACE_ID "$EXISTING_LOG_ANALYTICS_WORKSPACE_ID"
# azd env set EXISTING_APP_INSIGHTS_ID "$EXISTING_APP_INSIGHTS_ID"
```

#### Step 4: Deploy ContentFlow

After configuration, deploy with a single command:

```bash
azd up
```

This will:
1. ✅ Validate all AI LZ parameters
2. ✅ Deploy ContentFlow services with private endpoints
3. ✅ Connect to existing AI LZ VNet
4. ✅ Register private DNS records in existing Private DNS Zones
5. ✅ Create managed identities and role assignments
6. ✅ Output service endpoints (accessible only from within AI LZ VNet)

**Deployment from Local Machine vs JumpBox VM:**
- **Local machine**: Use `azd up` if you have VPN or network access to the AI LZ VNet
- **JumpBox VM**: For secure deployments, use the Jump VM from within the AI LZ (see "Deploying from JumpBox VM" below)


**Architecture:**
- ✅ Private endpoints for all services (no public internet exposure)
- ✅ Integrates with existing AI Landing Zone VNet
- ✅ Uses existing DNS zones for private resolution
- ✅ Centralized logging and monitoring
- ✅ Enterprise security compliance
- ✅ Multi-layer network isolation

**Best for:**
- Enterprise environments with strict security policies
- Compliance-required deployments (HIPAA, SOC 2, etc.)
- Organizations with existing Azure and AI Landing Zone infrastructure
- High-security, air-gapped or restricted networks

**What Gets Deployed:**
- Container Apps with private endpoints
- Container Registry with private endpoints
- Storage Account with private endpoints
- Cosmos DB with private endpoints
- App Configuration with private endpoints
- Log Analytics & Application Insights
- Managed Identity for service authentication

**What Gets Integrated With (from AI LZ):**
- Existing Virtual Network
- Private subnets for endpoints (`pe-subnet`)
- Private subnets for container apps (`aca-env-subnet`)
- Existing Private DNS Zones:
  - Cognitive Services
  - Blob Storage
  - Queue Storage
  - Cosmos DB
  - App Configuration
  - Container Registry
  - Container Apps Environment
  - Key Vault (optional)
- Existing Log Analytics Workspace (optional)
- Existing Application Insights (optional)

> **⚠️ Important Note on Queue Storage DNS Zone**: Some AI Landing Zone deployments may not include the `privatelink.queue.core.windows.net` DNS Zone. The ContentFlow deployment will succeed without it, but the Worker service will not function until this zone is created. If the helper script reports that the Queue Storage DNS Zone is missing, coordinate with your AILZ administrator to create it. See the [troubleshooting section](#troubleshooting) for details.

**Duration:** 10-15 minutes (depends on existing AI LZ setup)

---

#### Step 5: Deploy from JumpBox VM (Recommended for Secure Environments)

For enterprise environments, it's recommended to deploy ContentFlow from within the AI LZ VNet using the JumpBox VM:

**Prerequisites:**
- JumpBox VM retrieved by the helper script (check `ailz-resources.env` for `JUMPBOX_VM_NAME`)
- SSH/RDP access to the JumpBox VM
- Git, Azure CLI, Azure Developer CLI, and required runtime tools installed on JumpBox

**Option A: Deploy from JumpBox via SSH**

```bash
# 1. Connect to JumpBox VM
ssh azureuser@<jumpbox-ip>

# 2. Clone ContentFlow repository
git clone https://github.com/Azure/contentflow.git
cd contentflow

# 3. Authenticate with Azure
az login
azd auth login

# 4. Create azd environment (same as Step 3)
azd env new
azd env set DEPLOYMENT_MODE ailz-integrated

# 5. Set all resource IDs (or load from file if available)
azd env set EXISTING_VNET_RESOURCE_ID "<your-vnet-id>"
# ... (set all required variables)

# 6. Deploy ContentFlow
azd up
```

**Option B: Deploy from JumpBox using Environment File**

If you want to pre-stage the configuration:

```bash
# 1. On your local machine, generate the resource IDs:
cd contentflow/infra/scripts
./get-ailz-resources.sh

# 2. Copy ailz-resources.env to JumpBox:
scp infra/scripts/ailz-resources.env azureuser@<jumpbox-ip>:~/ 

# 3. On JumpBox, clone and configure:
ssh azureuser@<jumpbox-ip>
git clone https://github.com/Azure/contentflow.git
cd contentflow

az login
azd auth login

# Create environment and load resource IDs
azd env new
azd env set DEPLOYMENT_MODE ailz-integrated

source ~/ailz-resources.env
azd env set EXISTING_VNET_RESOURCE_ID "$EXISTING_VNET_RESOURCE_ID"
azd env set PRIVATE_ENDPOINT_SUBNET_NAME "$PRIVATE_ENDPOINT_SUBNET_NAME"
# ... (load all other variables)

# 4. Deploy
azd up
```

**Benefits of JumpBox Deployment:**
- ✅ Deployment originates from within the VNet (no need for public network access)
- ✅ All Container Apps are provisioned with proper VNet integration
- ✅ Better security compliance for restricted networks
- ✅ Reduced exposure of deployment credentials
- ✅ Ideal for air-gapped or highly restricted environments

---


### AILZ-Integrated Mode - Manual Configuration (Alternative)

If you prefer not to use the helper script, you can manually set each parameter:

For enterprise AI Landing Zone integration:

```bash
# Step 1: Gather AI Landing Zone Information
# You'll need the following from your existing AI LZ:
# - Virtual Network Resource ID
# - Private subnet names (pe-subnet, aca-env-subnet)
# - Private DNS Zone Resource IDs for each service

# Step 2: Clone and authenticate
git clone <repo-url>
cd contentflow
azd auth login

# Step 3: Create environment
azd env new
# Enter environment name: (e.g., 'prod-ailz')

# Step 4: Set deployment mode
azd env set DEPLOYMENT_MODE ailz-integrated

# Step 5: Configure AI LZ integration parameters
azd env set EXISTING_VNET_RESOURCE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Network/virtualNetworks/<vnet-name>

azd env set PRIVATE_ENDPOINT_SUBNET_NAME pe-subnet
azd env set CONTAINER_APPS_SUBNET_NAME aca-env-subnet

# Step 6: Set all required Private DNS Zone IDs
azd env set EXISTING_COGNITIVE_SERVICES_PRIVATE_DNS_ZONE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Network/privateDnsZones/privatelink.cognitiveservices.azure.com

azd env set EXISTING_BLOB_PRIVATE_DNS_ZONE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Network/privateDnsZones/privatelink.blob.core.windows.net

azd env set EXISTING_QUEUE_PRIVATE_DNS_ZONE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Network/privateDnsZones/privatelink.queue.core.windows.net

azd env set EXISTING_COSMOS_PRIVATE_DNS_ZONE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Network/privateDnsZones/privatelink.documents.azure.com

azd env set EXISTING_APP_CONFIG_PRIVATE_DNS_ZONE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Network/privateDnsZones/privatelink.azconfig.io

azd env set EXISTING_ACR_PRIVATE_DNS_ZONE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Network/privateDnsZones/privatelink.azurecr.io

azd env set EXISTING_CONTAINER_APPS_ENV_PRIVATE_DNS_ZONE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Network/privateDnsZones/privatelink.azurecontainerapps.io

# Optional: Use existing Log Analytics and Application Insights
azd env set EXISTING_LOG_ANALYTICS_WORKSPACE_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.OperationalInsights/workspaces/<la-name>

azd env set EXISTING_APP_INSIGHTS_ID /subscriptions/<sub-id>/resourceGroups/<rg>/providers/Microsoft.Insights/components/<ai-name>

# Step 7: Deploy
azd up
```

**Finding Your AI Landing Zone Resources:**

```bash
# List your AI LZ Virtual Network
az network vnet list --query "[?tags.environment=='ailz']" --output table

# Get resource IDs
az network vnet show --name <vnet-name> --resource-group <rg> --query id
az network private-dns-zone list --resource-group <rg> --output table
```

---

### Automated ACR Placeholder Import (AILZ No-Egress VNets)

In AILZ environments **without internet egress** (no NAT Gateway), Container Apps cannot pull placeholder images from the public Microsoft Container Registry (MCR) during initial provisioning.

**ContentFlow solves this automatically:**

1. **Always creates a new ACR per workload** — maintains Zero Trust / workload isolation (never shares a central ACR)
2. **Enables trusted Azure services** — sets `networkRuleBypassOptions: 'AzureServices'` on the ACR, allowing server-side operations even when the ACR has private endpoints
3. **Automated postprovision hook** — after Bicep provisions infrastructure, automatically imports the placeholder:
   ```bash
   az acr import --name <new-acr> \
     --source mcr.microsoft.com/k8se/quickstart:latest \
     --image placeholder:latest
   ```
4. **Non-blocking design** — Container Apps use the ACA platform-cached image `k8se/quickstart` during provisioning; the import is defensive

**Benefits:**

✅ **Zero Trust compliance** — each workload has its own ACR  
✅ **`azd up` remains one command** — fully automated, no manual steps  
✅ **Works from jumpbox without Docker** — `az acr import` is server-side  
✅ **Non-blocking** — ACA platform caches `k8se/quickstart`, provisioning succeeds even if import fails  
✅ **CI/CD ready** — no human intervention required

**How It Works:**

The `postprovision` hook in [azure.yaml](../azure.yaml) runs [post-provision.sh](scripts/post-provision.sh) after Bicep completes:

```bash
# Conditional import (only in AILZ mode)
if [ "$DEPLOYMENT_MODE" = "ailz-integrated" ]; then
  az acr import \
    --name "$ACR_NAME" \
    --source mcr.microsoft.com/k8se/quickstart:latest \
    --image placeholder:latest
fi
```

- **Basic mode**: Skip import (ACR is public, MCR reachable)
- **AILZ mode**: Import runs server-side via trusted services bypass (no client-side Docker or internet needed)

**Troubleshooting:**

If the import fails (rare), you can manually import from a machine with internet + ACR access:

```bash
# Get ACR name from azd environment
ACR_NAME=$(azd env get-value AZURE_CONTAINER_REGISTRY_NAME)

# Manual import
az acr import --name $ACR_NAME \
  --source mcr.microsoft.com/k8se/quickstart:latest \
  --image placeholder:latest
```

---

## Optional: Azure Service Bus connector

ContentFlow can deploy an Azure Service Bus namespace so that external systems trigger pipelines with queue messages (`azure_service_bus_input`) and receive results as messages (`azure_service_bus_output`). The component is optional and works in both deployment modes. When it is disabled, nothing is deployed, no app setting is added, and the Service Bus outputs are empty (`SERVICE_BUS_ENABLED=false`).

### What is deployed

When enabled, the deployment creates:

- A Service Bus namespace named `sb-<token>` (`<token>` is the same unique resource token used by the other resources), created with an Azure Verified Module. Local (shared key) authentication is disabled and the minimum TLS version is 1.2; access is Microsoft Entra ID only.
- Two queues, `contentflow-input` and `contentflow-output` (names are configurable), with a 1-minute message lock, a maximum delivery count of 10, dead-lettering on message expiration, and [duplicate detection](#duplicate-detection-on-by-default) (on by default, 10-minute window).
- Role assignments on the namespace: **Azure Service Bus Data Sender** and **Azure Service Bus Data Receiver** for the ContentFlow managed identity, and the same two roles for the principal that runs the deployment (when known), so you can send and receive test messages.
- In `ailz-integrated` mode: a private endpoint `sb-<token>-pe` in the AI Landing Zone private endpoint subnet, registered in the existing `privatelink.servicebus.windows.net` private DNS zone.
- Container Apps environment variables on the API and the worker (see [Pipeline settings](#pipeline-settings-and-outputs)).

### Enable or disable it

`enableServiceBus` has no default, so `azd up` asks whether to deploy the connector resources when the azd environment does not set it. To skip the prompt, set the value beforehand:

```bash
azd env set ENABLE_SERVICE_BUS true    # deploy the Service Bus connector resources
azd env set ENABLE_SERVICE_BUS false   # leave the deployment unchanged
azd up
```

#### Existing environments and CI

Environments created before this option existed, and non-interactive runs such as `azd provision --no-prompt` or CI pipelines, cannot answer the prompt. Set `ENABLE_SERVICE_BUS` in those environments before provisioning; `azd env set ENABLE_SERVICE_BUS false` keeps the deployment unchanged. An answer given at the prompt is stored by azd in the environment configuration, not in the environment's `.env` file, so scripts that read `.env` do not see it.

#### Optional variables

These are azd inputs:

| azd variable | Bicep parameter | Default | Purpose |
|---|---|---|---|
| `ENABLE_SERVICE_BUS` | `enableServiceBus` | none (azd prompts) | Deploy the Service Bus connector resources |
| `SERVICE_BUS_SKU` | `serviceBusSkuName` | empty (see table below) | `Standard` or `Premium`; leave empty for the mode default |
| `SERVICE_BUS_INPUT_QUEUE` | `serviceBusInputQueueName` | `contentflow-input` | Name of the queue that input pipelines read from |
| `SERVICE_BUS_OUTPUT_QUEUE` | `serviceBusOutputQueueName` | `contentflow-output` | Name of the queue that output executors publish to |
| `SERVICE_BUS_DUPLICATE_DETECTION` | `serviceBusRequiresDuplicateDetection` | `true` | `true` or `false`: create both queues with duplicate detection. On by default; `false` turns it off. Set it before the queues are created: changing it on existing queues fails provisioning (see [Duplicate detection](#duplicate-detection-on-by-default)) |
| `SERVICE_BUS_DUPLICATE_DETECTION_WINDOW` | `serviceBusDuplicateDetectionWindow` | `PT10M` | Duplicate detection history window, an ISO 8601 duration from 20 seconds to 7 days; used only when duplicate detection is on |
| `EXISTING_SERVICE_BUS_PRIVATE_DNS_ZONE_ID` | `existingServiceBusPrivateDnsZoneId` | empty | Resource ID of `privatelink.servicebus.windows.net` (`ailz-integrated` mode only) |

The azd outputs `SERVICE_BUS_INPUT_QUEUE_NAME` and `SERVICE_BUS_OUTPUT_QUEUE_NAME` are the effective queue names after deployment. They use different names from the inputs on purpose, so a provisioning run never overwrites the values you set.

### Behavior by deployment mode

| | Basic mode | AILZ-integrated mode |
|---|---|---|
| **SKU** | Standard (default) | Premium (private endpoints require Premium) |
| **Network** | Public endpoint | Public network access disabled; private endpoint in the landing zone private endpoint subnet |
| **DNS** | Public DNS | Existing `privatelink.servicebus.windows.net` private DNS zone (not created by ContentFlow) |
| **Authentication** | Microsoft Entra ID only | Microsoft Entra ID only |
| **Prerequisite** | None | `EXISTING_SERVICE_BUS_PRIVATE_DNS_ZONE_ID` |

Premium has a higher fixed cost than Standard; review the [Service Bus pricing](https://azure.microsoft.com/pricing/details/service-bus/) before enabling it in AILZ mode.

### AILZ prerequisite: the private DNS zone

In `ailz-integrated` mode the landing zone owns the DNS zones. The `privatelink.servicebus.windows.net` zone must exist and be linked to the landing zone virtual network. The helper script discovers it together with the other zones:

```bash
cd infra/scripts
./get-ailz-resources.sh --auto-set   # sets EXISTING_SERVICE_BUS_PRIVATE_DNS_ZONE_ID in the azd environment
```

Without `--auto-set`, the zone ID is written to `ailz-resources.env`; set it manually if needed:

```bash
azd env set EXISTING_SERVICE_BUS_PRIVATE_DNS_ZONE_ID "<resource ID of privatelink.servicebus.windows.net>"
```

### Fail-fast checks

The checks run only when `ENABLE_SERVICE_BUS` is `true`, and they stop the deployment before any resource is created:

| Condition | Message (start) |
|---|---|
| `ailz-integrated` mode and no zone ID | `EXISTING_SERVICE_BUS_PRIVATE_DNS_ZONE_ID is required when the Service Bus connector is enabled in ailz-integrated mode. Run infra/scripts/get-ailz-resources.sh --auto-set ...` |
| `ailz-integrated` mode and `SERVICE_BUS_SKU` set to `Standard` | `Service Bus SKU must be Premium in ailz-integrated mode (private endpoints require Premium). Set SERVICE_BUS_SKU to Premium or leave it empty.` |

### Pipeline settings and outputs

When enabled, these environment variables are set on the API and worker Container Apps. Pipelines reference them with `${ENV_VAR}` substitution:

| Variable | Value |
|---|---|
| `SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE` | `<namespace>.servicebus.windows.net` |
| `SERVICE_BUS_INPUT_QUEUE_NAME` | Input queue name |
| `SERVICE_BUS_OUTPUT_QUEUE_NAME` | Output queue name |

```yaml
executors:
  - id: receive
    type: azure_service_bus_input
    settings:
      fully_qualified_namespace: "${SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE}"
      queue_name: "${SERVICE_BUS_INPUT_QUEUE_NAME}"
      batch_size: 1
      polling_interval_seconds: 30
  - id: publish
    type: azure_service_bus_output
    settings:
      fully_qualified_namespace: "${SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE}"
      entity_name: "${SERVICE_BUS_OUTPUT_QUEUE_NAME}"
```

The azd outputs `SERVICE_BUS_ENABLED`, `SERVICE_BUS_NAMESPACE_NAME`, `SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE`, `SERVICE_BUS_INPUT_QUEUE_NAME`, and `SERVICE_BUS_OUTPUT_QUEUE_NAME` are written to the azd environment (when the connector is disabled, `SERVICE_BUS_ENABLED` is `false` and the other outputs are empty strings). No secret or connection string is output. A working pipeline example is in `contentflow-lib/samples/45-service-bus-connector/`.

### Message producers and consumers

- Producers need network access to the namespace (private connectivity in AILZ mode) and the **Azure Service Bus Data Sender** role on the namespace or the input queue. Shared key authentication is disabled.
- A message body is JSON (or text). To pass a large payload (claim check), send a reference to a blob and set `blob_reference_field` on the input executor. `allowed_blob_storage_account` is then required: a reference to any other account is rejected. The executor maps the reference to the content identifier (`source_type: azure_blob`, `source_name` = the storage account, plus `container` and `path`) so an `azure_blob_content_retriever` executor can fetch the payload; the message origin stays in `data.service_bus.source` (`<namespace>/<entity>`). The ContentFlow identity needs read access (for example **Storage Blob Data Reader**) on that storage account.
- Messages that cannot be mapped, including any blob reference error, are dead-lettered with reason `InvalidMessage`; messages that fail the optional content checks (below) use the reason `ContentValidationFailed`. Messages whose hand-off fails are redelivered and moved to the dead-letter queue after 10 delivery attempts. Monitor the dead-letter queues.
- Optional content checks on the input executor isolate well-formed messages that do not meet the pipeline's contract, before an execution starts. `required_fields` lists dot paths in the JSON body that must exist and be non-empty (for example `incident.id, severity`); `json_schema` is a JSON schema (an object, JSON text, or `${ENV_VAR}` holding JSON text) that the body must satisfy. The schema is checked when the executor is created, and its references must resolve inside the schema itself (remote documents are never fetched). A message that fails is dead-lettered with reason `ContentValidationFailed` (abandoned when `dead_letter_invalid_messages` is `false`). The dead-letter description lists failing locations only, for example `Content validation failed: missing or empty: incident.id; /severity [#/properties/severity/enum]`: at most 10 entries plus the number omitted, and at most 4,096 characters. It never contains field values, allowed values, or message keys that the schema does not declare (shown as `*`). Without these settings nothing changes.
- Consumers of the output queue need the **Azure Service Bus Data Receiver** role.

### Duplicate detection (on by default)

Producers retry, so the same message can arrive more than once. By default the deployment creates the input and output queues with duplicate detection: Service Bus discards a message whose message ID it has already seen within a time window (10 minutes by default). Nothing needs to be set for that. To turn it off, or to change the window, set the azd values **before the `azd up` that creates the queues**:

```bash
azd env set SERVICE_BUS_DUPLICATE_DETECTION false          # accepted values: true (default) or false
azd env set SERVICE_BUS_DUPLICATE_DETECTION_WINDOW PT10M   # optional: ISO 8601 duration, 20 seconds to 7 days (default PT10M)
azd up
```

- **On by default.** With the value unset or `true`, new queues are created with duplicate detection and the history window. With `false`, the queues are created with the same properties as before this option existed, and the window value is ignored.
- **Upgrade note: queues created without detection.** A deployment whose queues were created without duplicate detection (before this default, or outside this template) must keep that setting: run `azd env set SERVICE_BUS_DUPLICATE_DETECTION false` before provisioning, or recreate the queues or use new queue names. Otherwise provisioning fails with error 40000 (below).
- **Set when the queues are created; changing it later fails provisioning.** Service Bus does not allow enabling or disabling duplicate detection on a queue that already exists. A provisioning run that changes the value for existing queues fails with `Bad Request`, sub code 40000 (`The value for the 'requiresDuplicateDetection' property of an existing Queue(or Topic) can't be changed`). This also applies to setting `SERVICE_BUS_DUPLICATE_DETECTION` to `false` on queues that were created with detection. To recover from a failed run, set the azd value back to the one the queues were created with. To change it for a deployment whose queues already exist, drain the queues, delete them, and provision again, or set new queue names (`SERVICE_BUS_INPUT_QUEUE`, `SERVICE_BUS_OUTPUT_QUEUE`) and point producers and consumers to them. Deleting a queue discards the messages it still holds. The window can be changed later only on a queue that was created with detection enabled. Reference: [Service Bus Resource Manager exceptions](https://learn.microsoft.com/azure/service-bus-messaging/service-bus-resource-manager-exceptions).
- **Producers must set the message ID to a business key for it to have effect.** Detection compares message IDs only: use a value that identifies the logical event (for example the event or incident identifier), and set it on every message. Messages without a meaningful ID are not recognized as duplicates, and two different events that share an ID are treated as duplicates. The ContentFlow output executor already builds a deterministic message ID (`message_id_template`).
- **Tier.** The Basic tier does not support duplicate detection. The deployment creates a Standard or Premium namespace, so the default works in both deployment modes.
- **Window and throughput.** Service Bus keeps a history of message IDs for the whole window, which reduces throughput as the window grows. Keep it as short as the producers' retry horizon.

For Terraform, see the [module README](terraform/modules/service-bus/README.md). Background: [Duplicate detection](https://learn.microsoft.com/azure/service-bus-messaging/duplicate-detection) and [Enable duplicate message detection](https://learn.microsoft.com/azure/service-bus-messaging/enable-duplicate-detection).

### Delivery guarantee and processing each message once

Service Bus delivers at least once: a producer retries, a message whose completion fails after the hand-off (lock lost, connection error) is redelivered, and the same event can be sent again as a new message. The worker processes each message once per pipeline anyway:

- **Idempotent intake (always on).** The source worker claims each message's idempotency key before it queues the processing task. The key is the message ID, or the values of `idempotency_key_fields` in the JSON body when the pipeline sets them (a business key, for example `event.id, event.last_modified`, which also catches the same event sent with a new message ID). A message whose key is completed, or claimed by a run still in progress, is completed as a duplicate, starts no execution, and is listed in the vault as a completed execution that "skipped duplicate item(s)". A run that completes marks its keys completed for `idempotency_retention_seconds` (7 days by default); a run that fails releases them, so the event can be sent again; a run that never ends (for example a stopped worker) stops blocking its keys after `idempotency_lease_seconds` (1 hour by default).
- **The claims** are documents in the Cosmos DB container `content_idempotency`, which every deployment creates (time to live enabled; each document expires on its own). A document holds a hash of the pipeline and the key, never the key values. Existing deployments must provision the infrastructure (`azd provision`, or `azd up`) before they run this worker version: without the container, Service Bus batches are handed back to the queue and dead-lettered after 10 deliveries.
- **One run per task.** The processing worker renews a task's queue message before it runs it and keeps it invisible while the run lasts, so a long run is not picked up by a second worker. A task received again after its execution completed is removed without running.

Consumers of the output queue should still be idempotent by message ID. The output executor builds its message ID from the content item (default `{id.unique_id}-{executor_id}`), so a repeated run produces the same ID. [Duplicate detection](#duplicate-detection-on-by-default) stays useful in front of the intake: it discards a producer retry with the same message ID before any work, and Service Bus lets you set it only when the queues are created (changing it on existing queues fails provisioning).

### Polling interval

The worker reads `polling_interval_seconds` from the saved pipeline when it first schedules it. If the setting is absent, it uses the worker's `DEFAULT_POLLING_INTERVAL_SECONDS` (60 seconds when the deployment sets `contentflow.worker.DEFAULT_POLLING_INTERVAL_SECONDS` in App Configuration, as the basic-mode post-provision hook does, otherwise the code default of 300), not the catalog default. Only pipelines attached to a vault are polled. The scheduler checks for ready pipelines every `SCHEDULER_SLEEP_INTERVAL_SECONDS` (5 seconds by default), which is the lower bound of the effective interval. Each polling cycle receives up to `max_results` messages (default 100) before the next wait.

### Disable it later

Set `ENABLE_SERVICE_BUS` to `false` and run `azd up` (or `azd provision`). The environment variables are removed from the API and worker, and the Service Bus outputs become empty. Provisioning is incremental, so an existing namespace is not deleted; remove it manually when you no longer need it.

### Terraform

The azd deployment stays on Bicep. For platform teams that manage infrastructure with Terraform, `infra/terraform/modules/service-bus` is a standalone module that creates the same namespace, queues, role assignments, and private endpoint behavior for both modes, and exposes `app_environment_variables` to wire into Container Apps. See its [README](terraform/modules/service-bus/README.md).

---

## Structure

```
infra/
├── bicep/                     # Bicep infrastructure templates
│   ├── main.bicep             # Main template (subscription-scoped)
│   ├── main.parameters.json   # Parameters file
│   ├── abbreviations.json     # Resource naming conventions
│   └── modules/               # Reusable Bicep modules
│       ├── container-app.bicep
│       ├── app-config-store.bicep
│       ├── app-insights.bicep
│       ├── container-apps-environment.bicep
│       ├── container-registry.bicep
│       ├── cosmos-db.bicep
│       ├── log-analytics-ws.bicep
│       ├── service-bus.bicep      # Optional Service Bus connector
│       ├── storage.bicep
│       ├── user-assigned-identity.bicep
│       └── ai-foundry.bicep
├── terraform/                 # Standalone Terraform modules (azd deploys with Bicep)
│   └── modules/service-bus/
└── scripts/                   # Deployment automation scripts
    ├── pre-provision.sh       # Pre-provisioning checks
    ├── post-provision.sh      # Post-provisioning setup
    ├── pre-deploy.sh          # Pre-deployment validation
    ├── post-deploy.sh         # Post-deployment summary
    ├── post-deploy-api.sh     # API-specific post-deploy
    ├── post-deploy-worker.sh  # Worker-specific post-deploy
    └── publish_foundry_agents.py  # Publish Foundry prompt agent definitions (YAML/JSON) as new agent versions
```

## Bicep Templates

### main.bicep
Main infrastructure template that provisions:
- Resource Group (if not already existing)
- Managed Identity (for Container Apps)
- Container Registry
- Container Apps Environment
- Storage Account (blob + queue)
- Cosmos DB with all required containers
- App Configuration Store
- AI Foundry Hub & Project
- Log Analytics & Application Insights
- Container Apps (api, worker, web)
- All necessary role assignments

**Scope**: Resource Group-level deployment  
**Compatible**: Azure Developer CLI (azd)

### Modules

Each module is a reusable component:
- **app-config-store.bicep**: App Configuration with key-values
- **app-insights.bicep**: Application Insights for monitoring
- **container-app.bicep**: Creates a Container App with configurable settings
- **container-apps-environment.bicep**: Container Apps Environment
- **container-registry.bicep**: Azure Container Registry
- **cosmos-db.bicep**: Cosmos DB account with containers
- **log-analytics-ws.bicep**: Log Analytics Workspace
- **service-bus.bicep**: Optional Service Bus namespace, queues, roles, and private endpoint (see [Optional: Azure Service Bus connector](#optional-azure-service-bus-connector))
- **storage.bicep**: Storage Account with blob container and queue
- **user-assigned-identity.bicep**: Managed Identity
- **ai-foundry.bicep**: AI Foundry Hub and Project

## Scripts

All scripts are bash scripts designed to run as azd hooks.

### Hook Execution Order

1. **pre-provision.sh** - Before infrastructure provisioning
   - Checks for required tools (az, azd)
   - Verifies Azure authentication

2. **Infrastructure Provisioning** (azd provision)
   - Deploys Bicep templates
   - Creates all Azure resources

3. **post-provision.sh** - After infrastructure provisioning
   - Creates storage queue
   - Displays resource information

4. **pre-deploy.sh** - Before service deployment
   - Validates infrastructure exists

5. **Service Deployment** (azd deploy)
   - Builds Docker images locally (requires Docker daemon running on the machine executing `azd`)
   - Pushes to ACR (via public endpoint in `basic` mode, via private endpoint in `ailz-integrated` mode — must be executed from within the AI LZ VNet, e.g. from the JumpBox VM)
   - Updates Container Apps

6. **post-deploy-{service}.sh** - After each service deployment
   - Service-specific post-deployment tasks

7. **post-deploy.sh** - After all services deployed
   - Displays endpoints and next steps

## Detailed AZD Usage

### Full Deployment (Mode 1 - Recommended)

Deploy everything with a single command:

```bash
azd up
```

**What happens:**
1. ✅ Checks for required tools and Azure authentication
2. ✅ Provisions all Azure infrastructure (Container Apps, Storage, Cosmos DB, etc.)
3. ✅ Builds Docker images for all services
4. ✅ Pushes images to Azure Container Registry
5. ✅ Deploys services to Container Apps
6. ✅ Configures application settings
7. ✅ Displays deployment summary with URLs

**Timeline:**
- First deployment: 10-15 minutes
- Subsequent deployments: 5-10 minutes

**Output:** Service URLs and connection information

---

### Infrastructure Only (Mode 2a)

Provision Azure resources without deploying services:

```bash
azd provision
```

**What happens:**
1. ✅ Creates Resource Group
2. ✅ Deploys Bicep templates
3. ✅ Provisions all Azure services:
   - Container Apps Environment
   - Container Registry
   - Storage Account
   - Cosmos DB
   - App Configuration
   - Application Insights
   - Log Analytics

**When to use:**
- Setting up infrastructure for team review
- Separating infrastructure and application deployment
- Iterating on infrastructure changes

**Next step:** Run `azd deploy` when ready to deploy services

---

### Deploy Services Only (Mode 2b)

Deploy/update services to existing infrastructure:

```bash
azd deploy
```

**Prerequisites:** Infrastructure must already exist (from `azd provision`)

**What happens:**
1. ✅ Builds Docker images
2. ✅ Pushes to Container Registry
3. ✅ Updates Container Apps with new images
4. ✅ Restarts services with new configuration

**When to use:**
- Updating application code
- Changing service configuration
- Testing new builds without recreating infrastructure

---

### Update Infrastructure Only

Modify infrastructure without redeploying services:

```bash
# Edit infrastructure files
# Then redeploy infrastructure
azd provision

# Services will continue running with existing deployment
```

---

### View Deployed Resources

```bash
# Get resource group name
azd env get-value AZURE_RESOURCE_GROUP

# List all resources
az resource list \
  --resource-group <resource-group-name> \
  --output table

# Get service URLs
azd env get-values
```

---

## Environment Variables

The infrastructure sets these key outputs:

- `AZURE_LOCATION` - Azure region
- `AZURE_RESOURCE_GROUP` - Resource group name
- `AZURE_CONTAINER_REGISTRY_ENDPOINT` - ACR login server (new or existing)
- `AZURE_CONTAINER_REGISTRY_NAME` - ACR name (new or existing)
- `COSMOS_DB_ENDPOINT` - Cosmos DB endpoint
- `STORAGE_ACCOUNT_NAME` - Storage account name
- `APP_CONFIG_ENDPOINT` - App Configuration endpoint
- `API_ENDPOINT` - API service URL
- `WORKER_ENDPOINT` - Worker service URL
- `WEB_ENDPOINT` - Web application URL
- `SERVICE_BUS_ENABLED`, `SERVICE_BUS_NAMESPACE_NAME`, `SERVICE_BUS_FULLY_QUALIFIED_NAMESPACE`, `SERVICE_BUS_INPUT_QUEUE_NAME`, `SERVICE_BUS_OUTPUT_QUEUE_NAME` - Optional Service Bus connector (empty when disabled)

## Best Practices

1. **Naming**: Resources use uniqueString() for unique names
2. **Security**: All services use managed identities
3. **Monitoring**: Log Analytics and Application Insights enabled
4. **Scaling**: Container Apps auto-scale based on HTTP traffic
5. **Configuration**: Centralized in App Configuration
6. **Secrets**: Use Azure Key Vault (optional, configured)

## Troubleshooting

### Common Issues and Solutions

#### 1. **Authentication Failed**
```
Error: Not authenticated. Use `azd auth login`
```

**Solution:**
```bash
azd auth login
# Or if you have multiple subscriptions
azd env select
```

---

#### 2. **Insufficient Permissions**
```
Error: The user does not have the required permissions
```

**Solution:** Ensure your Azure account has these roles:
- `Owner` or `Contributor` and `User Access Administrator` on the resource group
- Contact your Azure administrator if needed

---

#### 3. **Deployment Timeout**
```
Error: Deployment failed after 30 minutes
```

**Solution:**
- Check Azure service limits for your region
- Try deploying to a different region:
  ```bash
  azd env set AZURE_LOCATION eastus
  azd provision
  ```

---

#### 4. **Container Registry Issues**
```
Error: Failed to push image to registry
```

**Solution:**
```bash
# Verify authentication
az acr login --name <registry-name>

# Rebuild images
docker system prune -a
azd deploy
```

---

#### 5. **Resource Group Already Exists**
```
Error: Resource group '<name>' already exists
```

**Solution:**
```bash
# Use an existing environment
azd env select

# Or create a new environment
azd env new <new-env-name>
```

---

#### 6. **Missing Queue Storage Private DNS Zone (AILZ Mode)**
```
Error: LinkedInvalidPropertyId: Property id '' at path 'properties.privateDnsZoneConfigs[0].properties.privateDnsZoneId' is invalid
```
**Or:**
```
Worker logs show: Failed to resolve '<storage-account>.queue.core.windows.net'
```

**Symptoms:**
- Deployment completes successfully but Worker service cannot access Storage Queue
- DNS resolution fails for queue endpoint
- `get-ailz-resources.sh` script reports Queue Storage DNS Zone not found

**Root Cause:**
Azure Storage Account with private endpoints requires **two DNS Zones**:
- ✅ Blob Storage (`privatelink.blob.core.windows.net`) - Usually exists in AILZ
- ❌ Queue Storage (`privatelink.queue.core.windows.net`) - May be missing in some AILZ deployments

**Solution - Request AILZ Administrator to Create DNS Zone:**

1. **Coordinate with AILZ Admin** to create the missing DNS Zone:
   ```bash
   # Create Queue Storage Private DNS Zone
   az network private-dns zone create \
     --resource-group <ailz-resource-group> \
     --name privatelink.queue.core.windows.net
   
   # Link to AILZ VNet
   az network private-dns link vnet create \
     --resource-group <ailz-resource-group> \
     --zone-name privatelink.queue.core.windows.net \
     --name ailz-vnet-link \
     --virtual-network <ailz-vnet-name> \
     --registration-enabled false
   ```

2. **After DNS Zone is created**, re-run configuration and deployment:
   ```bash
   # On JumpBox or local machine
   cd contentflow/infra/scripts
   ./get-ailz-resources.sh --auto-set
   
   # Re-deploy (will create DNS zone group and register A record)
   azd provision --no-prompt
   ```

3. **Verify DNS resolution** from JumpBox:
   ```bash
   nslookup <storage-account-name>.queue.core.windows.net
   # Should resolve to private IP (10.0.0.x)
   ```

**Workaround (Temporary - Reduced Functionality):**
If Queue DNS Zone creation is pending, ContentFlow API and Web will work, but Worker service will not be able to process content until DNS zone is created.

---

### Checking Deployment Status

```bash
# Get all resource information
azd env get-values

# Check Container Apps status
az containerapp list --resource-group <resource-group-name> --output table

# View Container App logs
az containerapp logs show \
  --name <app-name> \
  --resource-group <resource-group-name>

# Check Application Insights
az monitor app-insights show \
  --resource-group <resource-group-name> \
  --name <app-insights-name>
```

---

### Debug Mode Deployment

For detailed deployment logs:

```bash
# Verbose provisioning
azd provision --debug

# Verbose deployment
azd deploy --debug
```

---

### View Deployment Logs

```bash
# Last deployment operation logs
az deployment sub show \
  --name <deployment-name> \
  --resource-group <resource-group-name>

# Activity log for resource group
az monitor activity-log list \
  --resource-group <resource-group-name> \
  --max-events 20
```

---

### Validate Bicep Templates

Before deploying, validate infrastructure templates:

```bash
cd infra/bicep
az bicep build --file main.bicep
```

---

## View Deployed Resources

```bash
# Get resource group name
azd env get-value AZURE_RESOURCE_GROUP

# List all resources
az resource list \
  --resource-group <resource-group-name> \
  --output table

# Get service URLs
azd env get-values
```

---

## References

- [Azure AI Landing Zones](https://github.com/Azure/AI-Landing-Zones)
- [Azure Developer CLI Documentation](https://learn.microsoft.com/azure/developer/azure-developer-cli/)
- [Bicep Documentation](https://learn.microsoft.com/azure/azure-resource-manager/bicep/)
- [Container Apps Documentation](https://learn.microsoft.com/azure/container-apps/)
