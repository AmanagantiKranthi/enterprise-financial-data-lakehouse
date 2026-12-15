terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = ">= 2.7, < 3.0"
    }
  }

  # State is local by default. For shared use, configure a remote backend, for example:
  # backend "s3" {
  #   bucket       = "<state-bucket>"
  #   key          = "financial-lakehouse/terraform.tfstate"
  #   region       = "ap-south-1"
  #   use_lockfile = true
  # }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "terraform"
      Repository  = "AmanagantiKranthi/enterprise-financial-data-lakehouse"
    }
  }
}
