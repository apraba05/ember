terraform { required_providers { aws = { source = "hashicorp/aws", version = "~> 5.0" } } }
provider "aws" { region = var.region }
variable "region" { type = string; default = "us-east-1" }
variable "appeals_bucket" { type = string; default = "ember-prebill-appeals" }
resource "aws_s3_bucket" "appeals" { bucket = var.appeals_bucket }
resource "aws_s3_bucket_server_side_encryption_configuration" "appeals" {
  bucket = aws_s3_bucket.appeals.id
  rule { apply_server_side_encryption_by_default { sse_algorithm = "AES256" } }
}
resource "aws_s3_bucket_public_access_block" "appeals" {
  bucket = aws_s3_bucket.appeals.id
  block_public_acls = true; block_public_policy = true; ignore_public_acls = true; restrict_public_buckets = true
}
