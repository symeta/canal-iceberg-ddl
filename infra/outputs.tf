output "account_id" { value = var.account_id }
output "region" { value = var.region }
output "name" { value = var.name }
output "node_arch" { value = var.node_arch }
output "bucket" { value = aws_s3_bucket.lake.bucket }
output "db_prefix" { value = local.db }
output "image_repo" { value = aws_ecr_repository.flink.repository_url }
output "flink_role_arn" { value = aws_iam_role.irsa["flink"].arn }
