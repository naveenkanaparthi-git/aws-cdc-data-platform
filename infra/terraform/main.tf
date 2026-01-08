terraform {
  required_version = ">= 1.5"
  
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  
  backend "s3" {
    # Configure backend in terraform.tfvars or environment
    # bucket = "your-terraform-state-bucket"
    # key    = "cdc-data-platform/terraform.tfstate"
    # region = "us-east-1"
  }
}

provider "aws" {
  region = var.aws_region
}

# S3 Buckets
resource "aws_s3_bucket" "raw" {
  bucket = "${var.project_name}-raw-${var.environment}"
  
  tags = {
    Name        = "${var.project_name}-raw"
    Environment = var.environment
    Purpose     = "CDC Raw Data"
  }
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    id     = "transition_to_ia"
    status = "Enabled"

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
  }

  rule {
    id     = "transition_to_glacier"
    status = "Enabled"

    transition {
      days          = 90
      storage_class = "GLACIER"
    }
  }

  rule {
    id     = "expire_old_versions"
    status = "Enabled"

    expiration {
      days = 365
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket" "curated" {
  bucket = "${var.project_name}-curated-${var.environment}"
  
  tags = {
    Name        = "${var.project_name}-curated"
    Environment = var.environment
    Purpose     = "Curated Data"
  }
}

resource "aws_s3_bucket_versioning" "curated" {
  bucket = aws_s3_bucket.curated.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "curated" {
  bucket = aws_s3_bucket.curated.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# IAM Role for CDC Capture Service
resource "aws_iam_role" "cdc_capture" {
  name = "${var.project_name}-cdc-capture-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "ec2.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "cdc_capture_s3" {
  name = "${var.project_name}-cdc-capture-s3-${var.environment}"
  role = aws_iam_role.cdc_capture.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*"
        ]
      }
    ]
  })
}

# IAM Role for Redshift
resource "aws_iam_role" "redshift" {
  name = "${var.project_name}-redshift-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "redshift.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "redshift_s3" {
  name = "${var.project_name}-redshift-s3-${var.environment}"
  role = aws_iam_role.redshift.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          aws_s3_bucket.curated.arn,
          "${aws_s3_bucket.curated.arn}/*",
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*"
        ]
      }
    ]
  })
}

# Redshift Cluster (optional - can use existing)
resource "aws_redshift_cluster" "main" {
  count = var.create_redshift ? 1 : 0

  cluster_identifier = "${var.project_name}-${var.environment}"
  database_name      = var.redshift_database_name
  master_username    = var.redshift_master_username
  master_password    = var.redshift_master_password
  node_type          = var.redshift_node_type
  cluster_type       = "single-node"
  skip_final_snapshot = var.environment != "prod"

  iam_roles = [aws_iam_role.redshift.arn]

  tags = {
    Name        = "${var.project_name}-redshift"
    Environment = var.environment
  }
}

# CloudWatch Log Group for CDC Capture
resource "aws_cloudwatch_log_group" "cdc_capture" {
  name              = "/aws/cdc-capture/${var.project_name}"
  retention_in_days = 30
}

# Outputs
output "raw_bucket_name" {
  value       = aws_s3_bucket.raw.id
  description = "Name of the raw S3 bucket"
}

output "curated_bucket_name" {
  value       = aws_s3_bucket.curated.id
  description = "Name of the curated S3 bucket"
}

output "redshift_endpoint" {
  value       = var.create_redshift ? aws_redshift_cluster.main[0].endpoint : null
  description = "Redshift cluster endpoint"
}

output "redshift_iam_role_arn" {
  value       = aws_iam_role.redshift.arn
  description = "IAM role ARN for Redshift to access S3"
}
