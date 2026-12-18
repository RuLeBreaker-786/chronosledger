terraform {
  required_version = ">= 1.5"
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 5.60" }
    archive = { source = "hashicorp/archive", version = "~> 2.4" }
    random  = { source = "hashicorp/random", version = "~> 3.6" }
  }
  # For a team setup, uncomment and point at a pre-created state bucket:
  # backend "s3" { bucket = "<tf-state-bucket>" key = "chronosledger/terraform.tfstate" region = "ap-south-1" }
}

# Credentials come from your AWS CLI profile / SSO / env vars. NEVER put keys in this file.
provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = var.project, Environment = var.env, ManagedBy = "terraform" }
  }
}

data "aws_caller_identity" "me" {}

resource "random_id" "suffix" {
  byte_length = 3
}

locals {
  name        = "${var.project}-${var.env}"
  lake_bucket = "${local.name}-lake-${random_id.suffix.hex}"
  athena_res  = "${local.name}-athena-results-${random_id.suffix.hex}"
}
