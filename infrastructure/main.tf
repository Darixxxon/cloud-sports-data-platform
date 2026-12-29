resource "azurerm_resource_group" "rg_sports" {
  name     = "rg-sports-data-${var.environment}"
  location = var.location_azure
}

resource "azurerm_storage_account" "datalake" {
  name                     = var.storage_account_name
  resource_group_name      = azurerm_resource_group.rg_sports.name
  location                 = azurerm_resource_group.rg_sports.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true
}

resource "azurerm_storage_data_lake_gen2_filesystem" "medallion" {
  for_each           = toset(["bronze", "silver", "gold"])
  name               = each.value
  storage_account_id = azurerm_storage_account.datalake.id
}