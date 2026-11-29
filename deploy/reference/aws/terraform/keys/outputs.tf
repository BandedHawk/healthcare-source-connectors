output "kek_arns" {
  value = { for k, v in aws_kms_key.kek : k => v.arn }
}

# For the key ceremony's export of each public half (INSTALL-AWS.md §4.3): aws kms get-public-key --key-id <alias>.
output "signing_aliases" {
  value = { for k, a in aws_kms_alias.signing : k => a.name }
}
