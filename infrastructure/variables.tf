variable "location_azure" {
  description = "Region w Azure, w którym powstaną zasoby"
  type        = string
  default     = "denmarkeast"
}

variable "environment" {
  description = "Nazwa środowiska (np. dev, prod)"
  type        = string
  default     = "dev"
}

variable "storage_account_name" {
  description = "Globalnie unikalna nazwa Storage Account (tylko małe litery i cyfry, 3-24 znaki)"
  type        = string
  default     = "stsportsdata2026dm"
}