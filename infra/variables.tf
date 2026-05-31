variable "project"            { default = "lakehouse" }
variable "environment"        { default = "dev" }
variable "aws_region"         { default = "us-east-1" }
variable "snowflake_account"  { sensitive = true }
variable "snowflake_user"     { sensitive = true }
variable "snowflake_password" { sensitive = true }
variable "snowflake_url"      { sensitive = true }
variable "tags" {
  default = {
    project     = "lakehouse-pipeline"
    environment = "dev"
    owner       = "data-engineering"
  }
}
