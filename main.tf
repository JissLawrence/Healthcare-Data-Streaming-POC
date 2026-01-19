# ===================================================================
# Healthcare Streaming POC - Azure Infrastructure
# Terraform Configuration for Event-Driven Architecture
# ===================================================================

terraform {
  required_version = ">= 1.5.0"
  
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.80"
    }
    azuread = {
      source  = "hashicorp/azuread"
      version = "~> 2.45"
    }
  }
  
  backend "azurerm" {
    resource_group_name  = "rg-terraform-state"
    storage_account_name = "stterraformstate"
    container_name       = "tfstate"
    key                  = "healthcare-streaming.tfstate"
  }
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = true
    }
    resource_group {
      prevent_deletion_if_contains_resources = false
    }
  }
}

# ===================================================================
# Local Variables
# ===================================================================

locals {
  project_name = "healthcare-streaming-poc"
  environment  = var.environment
  location     = var.location
  
  tags = {
    Project     = "Healthcare Streaming POC"
    Environment = var.environment
    ManagedBy   = "Terraform"
    Owner       = "DataEngineering"
    CostCenter  = "Innovation"
  }
  
  # Naming conventions
  resource_group_name  = "rg-${local.project_name}-${local.environment}"
  eventhub_namespace   = "evhns-${local.project_name}-${local.environment}"
  storage_account      = "st${replace(local.project_name, "-", "")}${local.environment}"
  databricks_workspace = "dbw-${local.project_name}-${local.environment}"
  key_vault_name       = "kv-${local.project_name}-${local.environment}"
  app_insights_name    = "appi-${local.project_name}-${local.environment}"
}

# ===================================================================
# Resource Group
# ===================================================================

resource "azurerm_resource_group" "main" {
  name     = local.resource_group_name
  location = local.location
  tags     = local.tags
}

# ===================================================================
# Event Hubs Namespace & Hubs (Kafka-compatible)
# ===================================================================

resource "azurerm_eventhub_namespace" "streaming" {
  name                = local.eventhub_namespace
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "Standard"
  capacity            = var.eventhub_capacity
  
  # Enable Kafka
  kafka_enabled = true
  
  # Auto-inflate for scaling
  auto_inflate_enabled     = true
  maximum_throughput_units = var.eventhub_max_throughput_units
  
  tags = local.tags
}

# Patient Vitals Event Hub
resource "azurerm_eventhub" "patient_vitals" {
  name                = "patient-vitals"
  namespace_name      = azurerm_eventhub_namespace.streaming.name
  resource_group_name = azurerm_resource_group.main.name
  partition_count     = 10
  message_retention   = 7
  
  capture_description {
    enabled  = true
    encoding = "Avro"
    
    destination {
      name                = "EventHubArchive.AzureBlockBlob"
      archive_name_format = "vitals/{Namespace}/{EventHub}/{PartitionId}/{Year}/{Month}/{Day}/{Hour}/{Minute}/{Second}"
      blob_container_name = azurerm_storage_container.eventhub_capture.name
      storage_account_id  = azurerm_storage_account.datalake.id
    }
  }
}

# HL7 Messages Event Hub
resource "azurerm_eventhub" "hl7_messages" {
  name                = "hl7-messages"
  namespace_name      = azurerm_eventhub_namespace.streaming.name
  resource_group_name = azurerm_resource_group.main.name
  partition_count     = 6
  message_retention   = 30  # Longer retention for audit
}

# Clinical Alerts Event Hub
resource "azurerm_eventhub" "clinical_alerts" {
  name                = "clinical-alerts"
  namespace_name      = azurerm_eventhub_namespace.streaming.name
  resource_group_name = azurerm_resource_group.main.name
  partition_count     = 3
  message_retention   = 90
}

# Consumer Groups for different applications
resource "azurerm_eventhub_consumer_group" "stream_analytics" {
  name                = "stream-analytics-cg"
  namespace_name      = azurerm_eventhub_namespace.streaming.name
  eventhub_name       = azurerm_eventhub.patient_vitals.name
  resource_group_name = azurerm_resource_group.main.name
}

resource "azurerm_eventhub_consumer_group" "databricks" {
  name                = "databricks-cg"
  namespace_name      = azurerm_eventhub_namespace.streaming.name
  eventhub_name       = azurerm_eventhub.patient_vitals.name
  resource_group_name = azurerm_resource_group.main.name
}

# ===================================================================
# Storage Account (Data Lake Gen2)
# ===================================================================

resource "azurerm_storage_account" "datalake" {
  name                     = local.storage_account
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = "GRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true  # Hierarchical namespace for ADLS Gen2
  
  # Security
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  
  # Networking
  network_rules {
    default_action = "Deny"
    bypass         = ["AzureServices"]
    ip_rules       = var.allowed_ip_addresses
  }
  
  tags = local.tags
}

# Storage Containers
resource "azurerm_storage_container" "bronze" {
  name                  = "bronze"
  storage_account_name  = azurerm_storage_account.datalake.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "silver" {
  name                  = "silver"
  storage_account_name  = azurerm_storage_account.datalake.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "gold" {
  name                  = "gold"
  storage_account_name  = azurerm_storage_account.datalake.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "eventhub_capture" {
  name                  = "eventhub-capture"
  storage_account_name  = azurerm_storage_account.datalake.name
  container_access_type = "private"
}

resource "azurerm_storage_container" "checkpoints" {
  name                  = "checkpoints"
  storage_account_name  = azurerm_storage_account.datalake.name
  container_access_type = "private"
}

# ===================================================================
# Azure Databricks Workspace
# ===================================================================

resource "azurerm_databricks_workspace" "analytics" {
  name                = local.databricks_workspace
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "premium"
  
  custom_parameters {
    no_public_ip        = true
    virtual_network_id  = azurerm_virtual_network.main.id
    public_subnet_name  = azurerm_subnet.databricks_public.name
    private_subnet_name = azurerm_subnet.databricks_private.name
  }
  
  tags = local.tags
}

# ===================================================================
# Stream Analytics Job
# ===================================================================

resource "azurerm_stream_analytics_job" "vitals_processor" {
  name                                     = "saj-vitals-processor-${local.environment}"
  resource_group_name                      = azurerm_resource_group.main.name
  location                                 = azurerm_resource_group.main.location
  compatibility_level                      = "1.2"
  data_locale                              = "en-GB"
  events_late_arrival_max_delay_in_seconds = 30
  events_out_of_order_max_delay_in_seconds = 5
  events_out_of_order_policy               = "Adjust"
  output_error_policy                      = "Drop"
  streaming_units                          = var.stream_analytics_units
  
  transformation_query = file("${path.module}/../stream-analytics-jobs/vitals_alerting.asaql")
  
  tags = local.tags
}

# Stream Analytics Input - Event Hub
resource "azurerm_stream_analytics_stream_input_eventhub" "vitals_input" {
  name                         = "PatientVitalsInput"
  stream_analytics_job_name    = azurerm_stream_analytics_job.vitals_processor.name
  resource_group_name          = azurerm_resource_group.main.name
  eventhub_consumer_group_name = azurerm_eventhub_consumer_group.stream_analytics.name
  eventhub_name                = azurerm_eventhub.patient_vitals.name
  servicebus_namespace         = azurerm_eventhub_namespace.streaming.name
  
  serialization {
    type     = "Json"
    encoding = "UTF8"
  }
}

# ===================================================================
# Key Vault for Secrets Management
# ===================================================================

data "azurerm_client_config" "current" {}

resource "azurerm_key_vault" "secrets" {
  name                       = local.key_vault_name
  location                   = azurerm_resource_group.main.location
  resource_group_name        = azurerm_resource_group.main.name
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  soft_delete_retention_days = 7
  purge_protection_enabled   = true
  
  # Network rules
  network_acls {
    default_action = "Deny"
    bypass         = "AzureServices"
    ip_rules       = var.allowed_ip_addresses
  }
  
  tags = local.tags
}

# Store Event Hub connection strings
resource "azurerm_key_vault_secret" "eventhub_connection" {
  name         = "eventhub-connection-string"
  value        = azurerm_eventhub_namespace.streaming.default_primary_connection_string
  key_vault_id = azurerm_key_vault.secrets.id
}

resource "azurerm_key_vault_secret" "storage_connection" {
  name         = "storage-connection-string"
  value        = azurerm_storage_account.datalake.primary_connection_string
  key_vault_id = azurerm_key_vault.secrets.id
}

# ===================================================================
# Application Insights for Monitoring
# ===================================================================

resource "azurerm_log_analytics_workspace" "monitoring" {
  name                = "law-${local.project_name}-${local.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "PerGB2018"
  retention_in_days   = 30
  
  tags = local.tags
}

resource "azurerm_application_insights" "monitoring" {
  name                = local.app_insights_name
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  workspace_id        = azurerm_log_analytics_workspace.monitoring.id
  application_type    = "other"
  
  tags = local.tags
}

# ===================================================================
# Virtual Network (for private endpoints)
# ===================================================================

resource "azurerm_virtual_network" "main" {
  name                = "vnet-${local.project_name}-${local.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  address_space       = ["10.0.0.0/16"]
  
  tags = local.tags
}

resource "azurerm_subnet" "databricks_public" {
  name                 = "snet-databricks-public"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = ["10.0.1.0/24"]
  
  delegation {
    name = "databricks"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action"
      ]
    }
  }
}

resource "azurerm_subnet" "databricks_private" {
  name                 = "snet-databricks-private"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = ["10.0.2.0/24"]
  
  delegation {
    name = "databricks"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action"
      ]
    }
  }
}

# ===================================================================
# Outputs
# ===================================================================

output "resource_group_name" {
  value = azurerm_resource_group.main.name
}

output "eventhub_namespace" {
  value = azurerm_eventhub_namespace.streaming.name
}

output "storage_account_name" {
  value = azurerm_storage_account.datalake.name
}

output "databricks_workspace_url" {
  value = "https://${azurerm_databricks_workspace.analytics.workspace_url}"
}

output "key_vault_uri" {
  value = azurerm_key_vault.secrets.vault_uri
}

output "application_insights_instrumentation_key" {
  value     = azurerm_application_insights.monitoring.instrumentation_key
  sensitive = true
}

output "eventhub_vitals_endpoint" {
  value = "${azurerm_eventhub_namespace.streaming.name}.servicebus.windows.net:9093"
}
