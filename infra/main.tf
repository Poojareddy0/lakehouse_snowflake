terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.30"
    }
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.87"
    }
  }

  backend "s3" {
    bucket = "lakehouse-tfstate"
    key    = "lakehouse/terraform.tfstate"
    region = "us-east-1"
  }
}

provider "aws" { region = var.aws_region }

provider "snowflake" {
  account  = var.snowflake_account
  username = var.snowflake_user
  password = var.snowflake_password
  role     = "SYSADMIN"
}

# ── S3 Lakehouse Buckets ───────────────────────────────────────────────────────
resource "aws_s3_bucket" "bronze" {
  bucket = "${var.project}-bronze-${var.environment}"
  tags   = merge(var.tags, { layer = "bronze" })
}

resource "aws_s3_bucket" "silver" {
  bucket = "${var.project}-silver-${var.environment}"
  tags   = merge(var.tags, { layer = "silver" })
}

resource "aws_s3_bucket" "gold" {
  bucket = "${var.project}-gold-${var.environment}"
  tags   = merge(var.tags, { layer = "gold" })
}

resource "aws_s3_bucket" "scripts" {
  bucket = "${var.project}-scripts-${var.environment}"
  tags   = var.tags
}

# Enable versioning on all buckets
resource "aws_s3_bucket_versioning" "bronze" {
  bucket = aws_s3_bucket.bronze.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_versioning" "silver" {
  bucket = aws_s3_bucket.silver.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_versioning" "gold" {
  bucket = aws_s3_bucket.gold.id
  versioning_configuration { status = "Enabled" }
}

# Lifecycle policies — move old data to cheaper storage tiers
resource "aws_s3_bucket_lifecycle_configuration" "bronze" {
  bucket = aws_s3_bucket.bronze.id
  rule {
    id     = "bronze-tiering"
    status = "Enabled"
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER"
    }
    expiration { days = 365 }
  }
}

# ── AWS Glue ───────────────────────────────────────────────────────────────────
resource "aws_glue_catalog_database" "bronze" {
  name = "${var.project}_bronze"
}
resource "aws_glue_catalog_database" "silver" {
  name = "${var.project}_silver"
}
resource "aws_glue_catalog_database" "gold" {
  name = "${var.project}_gold"
}

resource "aws_iam_role" "glue" {
  name = "${var.project}-glue-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3" {
  name = "${var.project}-glue-s3"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["s3:*"]
        Resource = [
          aws_s3_bucket.bronze.arn, "${aws_s3_bucket.bronze.arn}/*",
          aws_s3_bucket.silver.arn, "${aws_s3_bucket.silver.arn}/*",
          aws_s3_bucket.gold.arn,   "${aws_s3_bucket.gold.arn}/*",
          aws_s3_bucket.scripts.arn,"${aws_s3_bucket.scripts.arn}/*",
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["glue:*", "lakeformation:*"]
        Resource = ["*"]
      }
    ]
  })
}

# Glue ETL Jobs
resource "aws_glue_job" "bronze_to_silver" {
  name         = "${var.project}-bronze-to-silver"
  role_arn     = aws_iam_role.glue.arn
  glue_version = "4.0"
  worker_type  = "G.1X"
  number_of_workers = 2

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/glue_jobs/bronze_to_silver.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-job-insights"              = "true"
    "--TempDir"                          = "s3://${aws_s3_bucket.scripts.bucket}/tmp/"
    "--BRONZE_BUCKET"                    = aws_s3_bucket.bronze.bucket
    "--SILVER_BUCKET"                    = aws_s3_bucket.silver.bucket
    "--additional-python-modules"        = "pyiceberg==0.5.1"
  }
  tags = var.tags
}

resource "aws_glue_job" "silver_to_gold" {
  name         = "${var.project}-silver-to-gold"
  role_arn     = aws_iam_role.glue.arn
  glue_version = "4.0"
  worker_type  = "G.1X"
  number_of_workers = 2

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.scripts.bucket}/glue_jobs/silver_to_gold.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--SILVER_BUCKET"                    = aws_s3_bucket.silver.bucket
    "--GOLD_BUCKET"                      = aws_s3_bucket.gold.bucket
    "--SNOWFLAKE_URL"                    = var.snowflake_url
  }
  tags = var.tags
}

# ── Snowflake ─────────────────────────────────────────────────────────────────
resource "snowflake_database" "lakehouse" {
  name    = upper("${var.project}_${var.environment}")
  comment = "Cloud-native lakehouse gold layer"
}

resource "snowflake_warehouse" "lakehouse" {
  name           = upper("${var.project}_wh")
  warehouse_size = "X-SMALL"
  auto_suspend   = 60   # suspend after 60s idle — FinOps
  auto_resume    = true
  comment        = "Lakehouse compute warehouse"
}

resource "snowflake_schema" "marts" {
  database = snowflake_database.lakehouse.name
  name     = "MARTS"
}

resource "snowflake_schema" "finops" {
  database = snowflake_database.lakehouse.name
  name     = "FINOPS"
}

# ── CloudWatch — pipeline monitoring ─────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "gold_freshness" {
  alarm_name          = "${var.project}-gold-layer-stale"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "gold_layer_age_minutes"
  namespace           = "Lakehouse/Pipeline"
  period              = 300
  statistic           = "Maximum"
  threshold           = 60
  alarm_description   = "Gold layer freshness SLA breach — older than 60 minutes"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  tags                = var.tags
}

resource "aws_sns_topic" "alerts" {
  name = "${var.project}-alerts"
  tags = var.tags
}
