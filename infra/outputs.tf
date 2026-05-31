output "bronze_bucket" { value = aws_s3_bucket.bronze.bucket }
output "silver_bucket" { value = aws_s3_bucket.silver.bucket }
output "gold_bucket"   { value = aws_s3_bucket.gold.bucket }
output "glue_role_arn" { value = aws_iam_role.glue.arn }
output "snowflake_database" { value = snowflake_database.lakehouse.name }
output "sns_topic_arn" { value = aws_sns_topic.alerts.arn }
