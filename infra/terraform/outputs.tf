output "public_name" {
  description = "Public name of proxy."
  value       = azurerm_public_ip.proxy.fqdn
}

output "public_address" {
  description = "Public address of proxy."
  value       = azurerm_public_ip.proxy.ip_address
}
