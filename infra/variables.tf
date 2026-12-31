variable "account_id" {
  type        = string
  description = "要部署到的 AWS 账号 ID"
}

variable "region" {
  type    = string
  default = "us-west-2"
}

variable "name" {
  type        = string
  default     = "canal-ddl-poc"
  description = "所有资源的名称前缀：小写字母、数字、连字符，不超过 25 个字符"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,24}$", var.name))
    error_message = "name 只能用小写字母、数字、连字符，以字母开头，不超过 25 个字符。"
  }
}

variable "api_allowed_cidrs" {
  type        = list(string)
  description = "允许访问 EKS API 的公网地址，例如 [\"203.0.113.10/32\"]"
}

variable "kubernetes_version" {
  type    = string
  default = "1.35"
}

variable "node_arch" {
  type        = string
  default     = "arm64"
  description = "arm64 或 amd64，要和 node_instance_type、镜像架构一致"
}

variable "node_instance_type" {
  type    = string
  default = "m7g.xlarge"
}

variable "node_count" {
  type    = number
  default = 3
}
