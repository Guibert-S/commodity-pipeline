terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Team setup: keep the state in S3 so everyone shares it (and it is locked during apply).
  # backend "s3" {
  #   bucket       = "my-terraform-state"
  #   key          = "commodity-pipeline/terraform.tfstate"
  #   region       = "eu-central-1"
  #   use_lockfile = true
  # }
}

provider "aws" {
  region = var.region

  default_tags { # every resource gets these tags: cost tracking, ownership
    tags = {
      project    = "commodity-pipeline"
      managed_by = "terraform"
      env        = var.environment
    }
  }
}
