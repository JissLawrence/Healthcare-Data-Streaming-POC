# ===================================================================
# Healthcare Streaming POC - Terraform Variables
# ===================================================================

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "dev"
  
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be dev, staging, or prod."
  }
}

variable "location" {
  description = "Azure region for resources"
  type        = string
  default     = "UK South"
}

variable "allowed_ip_addresses" {
  description = "IP addresses allowed to access resources"
  type        = list(string)
  default     = []
}

variable "eventhub_capacity" {
  description = "Event Hub throughput units (1-20)"
  type        = number
  default     = 2
  
  validation {
    condition     = var.eventhub_capacity >= 1 && var.eventhub_capacity <= 20
    error_message = "Event Hub capacity must be between 1 and 20."
  }
}

variable "eventhub_max_throughput_units" {
  description = "Maximum throughput units for auto-inflate"
  type        = number
  default     = 10
}

variable "stream_analytics_units" {
  description = "Streaming units for Stream Analytics job (1, 3, 6, 12, etc.)"
  type        = number
  default     = 3
  
  validation {
    condition     = contains([1, 3, 6, 12, 18, 24, 30, 36, 42, 48], var.stream_analytics_units)
    error_message = "Must be a valid streaming unit value."
  }
}

variable "databricks_sku" {
  description = "Databricks workspace SKU (standard, premium, trial)"
  type        = string
  default     = "premium"
}

variable "tags" {
  description = "Additional tags to apply to resources"
  type        = map(string)
  default     = {}
}
