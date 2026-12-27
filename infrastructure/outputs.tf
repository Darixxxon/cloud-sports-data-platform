output "resource_group_name" {
  description = "Nazwa utworzonej grupy zasobów"
  value       = azurerm_resource_group.rg_sports.name
}

output "storage_account_name" {
  description = "Nazwa utworzonego Storage Account"
  value       = azurerm_storage_account.datalake.name
}

output "datalake_primary_dfs_endpoint" {
  description = "Adres endpointu ADLS Gen2 (DFS)"
  value       = azurerm_storage_account.datalake.primary_dfs_endpoint
}

output "datalake_filesystems" {
  description = "Utworzone kontenery (filesystems) w ADLS Gen2"
  value       = [for fs in azurerm_storage_data_lake_gen2_filesystem.medallion : fs.name]
}