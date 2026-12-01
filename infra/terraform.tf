terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.24"
    }
  }
}


provider "aws" {
  region = "us-east-1"
}


# set up ecr for the image
# ebs volume for each instance
# security groups
# vpc 
# instance
# target group
# load balancer
