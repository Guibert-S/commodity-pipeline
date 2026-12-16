# Lesson 18 - INFRASTRUCTURE AS CODE: the AWS resources of the pipeline, described in
# files reviewed in pull requests like the rest of the code.
#   terraform init     download the AWS provider
#   terraform plan     show what would change (nothing is created)
#   terraform apply    create / update, after confirmation

data "aws_caller_identity" "current" {}

# trusted: by default, roles of this same account (an admin still has to grant them sts:AssumeRole)
locals {
  bucket  = "${var.lake_bucket_name}-${var.environment}"
  trusted = length(var.pipeline_trusted_principals) > 0 ? var.pipeline_trusted_principals : ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
}

# ----------------------------------------------------------------- data lake bucket
resource "aws_s3_bucket" "lake" {
  bucket = local.bucket
}

# Versioning: an overwrite or delete keeps the previous version (protection against
# a buggy job that rewrites a partition with bad data).
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

# Encryption at rest, with S3-managed keys (KMS would add per-key access control).
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

# A data lake is never public: block every way to make an object public.
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    object_ownership = "BucketOwnerEnforced" # ACLs disabled: access only through IAM
  }
}

# Lifecycle = cost control. Raw zone: cheaper storage class after 30 days.
# Old versions: deleted after 90 days. Failed multipart uploads: cleaned after 7 days.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "raw-to-infrequent-access"
    status = "Enabled"
    filter {
      prefix = "raw/"
    }
    transition {
      days          = var.raw_to_infrequent_access_days
      storage_class = "STANDARD_IA"
    }
  }

  rule {
    id     = "expire-old-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = var.noncurrent_version_retention_days
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.lake]
}

# Refuse plain HTTP requests (data in transit must be encrypted).
resource "aws_s3_bucket_policy" "lake" {
  bucket = aws_s3_bucket.lake.id
  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
  depends_on = [aws_s3_bucket_public_access_block.lake]
}

# ----------------------------------------------------------------- container registry
resource "aws_ecr_repository" "airflow" {
  name                 = "commodity-airflow"
  image_tag_mutability = "IMMUTABLE" # a tag always means the same image: reproducible deploys

  image_scanning_configuration {
    scan_on_push = true # known vulnerabilities reported on every push
  }
}

resource "aws_ecr_lifecycle_policy" "airflow" {
  repository = aws_ecr_repository.airflow.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "keep the last 20 images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 20 }
      action       = { type = "expire" }
    }]
  })
}

# ----------------------------------------------------------------- least-privilege access
# The pipeline may read and write objects of THIS bucket, and nothing else:
# no bucket deletion, no policy change, no other bucket.
data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "ListLake"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    sid       = "ReadWriteLakeObjects"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
}

resource "aws_iam_policy" "pipeline" {
  name   = "commodity-pipeline-lake-${var.environment}"
  policy = data.aws_iam_policy_document.pipeline.json
}

# Role assumed by the workloads (on EKS: through IRSA / Pod Identity): short-lived
# credentials instead of access keys stored somewhere.
data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = local.trusted
    }
  }
}

resource "aws_iam_role" "pipeline" {
  name                 = "commodity-pipeline-${var.environment}"
  assume_role_policy   = data.aws_iam_policy_document.assume.json
  max_session_duration = 3600
}

resource "aws_iam_role_policy_attachment" "pipeline" {
  role       = aws_iam_role.pipeline.name
  policy_arn = aws_iam_policy.pipeline.arn
}
