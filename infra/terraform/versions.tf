# Azure environment of guichet (WP-10, D-020, D-075, D-144).
# Run through infra/azure/azure.sh, which sets ARM_SUBSCRIPTION_ID from
# "az account show": Terraform authenticates with az login (D-053).
terraform {
  required_version = ">= 1.9"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {}
}
