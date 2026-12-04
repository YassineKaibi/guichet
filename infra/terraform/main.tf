# Three peered networks in three regions, 7 VMs (D-038, D-041, D-075, D-144).
# Every address of D-038 is kept; nftables on each VM does the filtering, the
# security groups only keep the Internet away from the internal VMs (INV-10).

locals {
  tags = { project = "guichet" }

  networks = {
    a = "10.20.0.0/28"
    b = "10.20.0.16/28"
    c = "10.20.0.32/27"
  }

  vms = {
    proxy   = { network = "a", address = "10.20.0.10" }
    app1    = { network = "b", address = "10.20.0.21" }
    app2    = { network = "b", address = "10.20.0.22" }
    broker  = { network = "b", address = "10.20.0.30" }
    worker1 = { network = "c", address = "10.20.0.41" }
    worker2 = { network = "c", address = "10.20.0.42" }
    base    = { network = "c", address = "10.20.0.50" }
  }

  # Each network peered with the two others, in both directions.
  peerings = {
    for pair in setproduct(keys(local.networks), keys(local.networks)) :
    "${pair[0]}-to-${pair[1]}" => { from = pair[0], to = pair[1] }
    if pair[0] != pair[1]
  }

  # Regions with internal VMs get a NAT gateway for outbound access (R-14).
  nat_networks = toset(["b", "c"])
}

# One group for the three regions: one destroy, one listing (D-144, Q-41).
# In region C, the one region D-148 kept.
resource "azurerm_resource_group" "guichet" {
  name     = "guichet-azure"
  location = var.regions["c"]
  tags     = local.tags
}

resource "azurerm_virtual_network" "net" {
  for_each            = local.networks
  name                = "guichet-${each.key}"
  location            = var.regions[each.key]
  resource_group_name = azurerm_resource_group.guichet.name
  address_space       = [each.value]
  tags                = local.tags
}

resource "azurerm_subnet" "net" {
  for_each             = local.networks
  name                 = "guichet-${each.key}"
  resource_group_name  = azurerm_resource_group.guichet.name
  virtual_network_name = azurerm_virtual_network.net[each.key].name
  address_prefixes     = [each.value]
}

resource "azurerm_virtual_network_peering" "peer" {
  for_each                     = local.peerings
  name                         = each.key
  resource_group_name          = azurerm_resource_group.guichet.name
  virtual_network_name         = azurerm_virtual_network.net[each.value.from].name
  remote_virtual_network_id    = azurerm_virtual_network.net[each.value.to].id
  allow_virtual_network_access = true
  allow_forwarded_traffic      = false
}

# Security groups (D-041): open inside 10.20.0.0/24, and 80, 443, 2222 to
# proxy only. Azure's default rules drop the rest of the Internet.
resource "azurerm_network_security_group" "net" {
  for_each            = local.networks
  name                = "guichet-${each.key}"
  location            = var.regions[each.key]
  resource_group_name = azurerm_resource_group.guichet.name
  tags                = local.tags

  security_rule {
    name                       = "subnet-in"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "*"
    source_address_prefix      = "10.20.0.0/24"
    source_port_range          = "*"
    destination_address_prefix = "10.20.0.0/24"
    destination_port_range     = "*"
  }

  dynamic "security_rule" {
    for_each = each.key == "a" ? [1] : []
    content {
      name                       = "proxy-in"
      priority                   = 110
      direction                  = "Inbound"
      access                     = "Allow"
      protocol                   = "Tcp"
      source_address_prefix      = "Internet"
      source_port_range          = "*"
      destination_address_prefix = local.vms.proxy.address
      destination_port_ranges    = ["80", "443", "2222"]
    }
  }
}

resource "azurerm_subnet_network_security_group_association" "net" {
  for_each                  = local.networks
  subnet_id                 = azurerm_subnet.net[each.key].id
  network_security_group_id = azurerm_network_security_group.net[each.key].id
}

resource "azurerm_public_ip" "nat" {
  for_each            = local.nat_networks
  name                = "guichet-nat-${each.key}"
  location            = var.regions[each.key]
  resource_group_name = azurerm_resource_group.guichet.name
  allocation_method   = "Static"
  sku                 = "Standard"
  tags                = local.tags
}

resource "azurerm_nat_gateway" "nat" {
  for_each            = local.nat_networks
  name                = "guichet-nat-${each.key}"
  location            = var.regions[each.key]
  resource_group_name = azurerm_resource_group.guichet.name
  sku_name            = "Standard"
  tags                = local.tags
}

resource "azurerm_nat_gateway_public_ip_association" "nat" {
  for_each             = local.nat_networks
  nat_gateway_id       = azurerm_nat_gateway.nat[each.key].id
  public_ip_address_id = azurerm_public_ip.nat[each.key].id
}

resource "azurerm_subnet_nat_gateway_association" "nat" {
  for_each       = local.nat_networks
  subnet_id      = azurerm_subnet.net[each.key].id
  nat_gateway_id = azurerm_nat_gateway.nat[each.key].id
}

# The public address and name of proxy (D-041, D-142).
resource "azurerm_public_ip" "proxy" {
  name                = "guichet-proxy"
  location            = var.regions["a"]
  resource_group_name = azurerm_resource_group.guichet.name
  allocation_method   = "Static"
  sku                 = "Standard"
  domain_name_label   = var.dns_label
  tags                = local.tags
}

resource "azurerm_network_interface" "vm" {
  for_each            = local.vms
  name                = "guichet-${each.key}"
  location            = var.regions[each.value.network]
  resource_group_name = azurerm_resource_group.guichet.name
  tags                = local.tags

  ip_configuration {
    name                          = "lan"
    subnet_id                     = azurerm_subnet.net[each.value.network].id
    private_ip_address_allocation = "Static"
    private_ip_address            = each.value.address
    public_ip_address_id          = each.key == "proxy" ? azurerm_public_ip.proxy.id : null
  }
}

resource "azurerm_linux_virtual_machine" "vm" {
  for_each              = local.vms
  name                  = "guichet-${each.key}"
  computer_name         = each.key
  location              = var.regions[each.value.network]
  resource_group_name   = azurerm_resource_group.guichet.name
  size                  = lookup(var.vm_size_by_network, each.value.network, var.vm_size)
  network_interface_ids = [azurerm_network_interface.vm[each.key].id]
  tags                  = local.tags

  # ops with the team key, sudo without password (D-050, D-117, D-143).
  admin_username                  = "ops"
  disable_password_authentication = true
  admin_ssh_key {
    username   = "ops"
    public_key = file(pathexpand(var.ssh_public_key_file))
  }
  custom_data = base64encode(file("${path.module}/cloud-init.yaml"))

  os_disk {
    caching              = "ReadWrite"
    storage_account_type = "StandardSSD_LRS"
  }

  source_image_reference {
    publisher = "Debian"
    offer     = "debian-13"
    sku       = "13-gen2"
    version   = "latest"
  }

  # The serial console, if a VM stops answering on SSH.
  boot_diagnostics {}

  # The NAT gateways give the internal VMs their outbound access before
  # cloud-init runs (R-14).
  depends_on = [azurerm_subnet_nat_gateway_association.nat]
}
