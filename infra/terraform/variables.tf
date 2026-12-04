# Values of D-041, D-075, D-142, D-143 and D-148. A change is a decision.

variable "regions" {
  description = "Region of each network (D-075, D-148): a holds proxy, b the gateways and the broker, c the workers and the database."
  type        = map(string)
  default = {
    a = "norwayeast"
    b = "swedencentral"
    c = "switzerlandnorth"
  }
}

variable "dns_label" {
  description = "DNS label of the public address of proxy, under <region a>.cloudapp.azure.com (D-142)."
  type        = string
  default     = "guichet-isimm"
}

variable "vm_size" {
  description = "Size of the 7 VMs (D-041)."
  type        = string
  default     = "Standard_B2ats_v2"
}

variable "vm_size_by_network" {
  description = "Size of the VMs of a network where Azure has no capacity for vm_size (D-149)."
  type        = map(string)
  default = {
    b = "Standard_B2ts_v2"
  }
}

variable "ssh_public_key_file" {
  description = "Team public key, deployed for ops (D-050)."
  type        = string
  default     = "~/.ssh/id_ed25519.pub"
}
