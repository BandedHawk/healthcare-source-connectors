# The control APIs' identity provider (ENVIRONMENT-SETUP.md §4 step 2; IDENTITY-PROVIDER.md §4.4): a Cognito user
# pool for the pipeline's staff, with MFA required, no self sign-up, a group a permission (control-application.yml)
# and one public app client for the operators' tool, by authorization code with PKCE.
#
# Cognito's access tokens carry client_id and no aud, so the control APIs check client_id: audience-claim client_id,
# audience the client's ID, roles-claim cognito:groups, mfa { amr: [mfa] } (INSTALL-AWS.md §4.2 has the settings).
# The pods fetch the issuer's keys from cognito-idp.<region>.amazonaws.com through the firewall (egress_domains).
# Federation to the customer's own provider is a change here, and needs IDENTITY-PROVIDER.md §4.4's MFA waiver.

locals {
  control_groups = ["sdh-viewers", "sdh-operators", "sdh-phi-export", "sdh-break-glass", "sdh-auditors",
  "sdh-audit-admins", "sdh-key-admins", "sdh-data-admins"]
}

resource "aws_cognito_user_pool" "control" {
  name                     = "${local.name}-control"
  deletion_protection      = "ACTIVE"
  mfa_configuration        = "ON"
  username_attributes      = ["email"]
  auto_verified_attributes = ["email"]
  user_pool_tier           = "ESSENTIALS"

  software_token_mfa_configuration { enabled = true }

  admin_create_user_config { allow_admin_create_user_only = true }

  # A break-glass member's sign-in alerts (break-glass.tf).
  lambda_config { post_authentication = aws_lambda_function.break_glass_sign_in.arn }

  password_policy {
    minimum_length                   = 14
    require_lowercase                = true
    require_uppercase                = true
    require_numbers                  = true
    require_symbols                  = true
    temporary_password_validity_days = 1
    password_history_size            = 12
  }

  account_recovery_setting {
    recovery_mechanism {
      name     = "admin_only"
      priority = 1
    }
  }

  # Sign-ins from a new place, or with a leaked password, need more (ESSENTIALS has none of this: PLUS does, at a
  # price a user a month; the customer decides).
  # user_pool_add_ons { advanced_security_mode = "ENFORCED" }
}

resource "aws_cognito_user_group" "control" {
  for_each     = toset(local.control_groups)
  name         = each.key
  user_pool_id = aws_cognito_user_pool.control.id
  description  = "Control API permission group (control-application.yml)"
}

resource "aws_cognito_user_pool_domain" "control" {
  domain                = var.cognito_domain_prefix
  user_pool_id          = aws_cognito_user_pool.control.id
  managed_login_version = 2
}

# The operators' client: public (no secret on a workstation), code with PKCE only, tokens for an hour, a refresh
# token for a working day, revocable.
resource "aws_cognito_user_pool_client" "operators" {
  name                                 = "${local.name}-operators"
  user_pool_id                         = aws_cognito_user_pool.control.id
  generate_secret                      = false
  allowed_oauth_flows_user_pool_client = true
  allowed_oauth_flows                  = ["code"]
  allowed_oauth_scopes                 = ["openid", "email"]
  supported_identity_providers         = ["COGNITO"]
  callback_urls                        = var.operator_callback_urls
  explicit_auth_flows                  = ["ALLOW_REFRESH_TOKEN_AUTH"]
  prevent_user_existence_errors        = "ENABLED"
  enable_token_revocation              = true
  access_token_validity                = 60
  id_token_validity                    = 60
  refresh_token_validity               = 12
  token_validity_units {
    access_token  = "minutes"
    id_token      = "minutes"
    refresh_token = "hours"
  }
}

# Managed login (version 2) shows its pages only for a client with a branding style; without one each sign-in
# gets "Login pages unavailable" (found 2026-12-01). Cognito's own look.
resource "aws_cognito_managed_login_branding" "operators" {
  user_pool_id                = aws_cognito_user_pool.control.id
  client_id                   = aws_cognito_user_pool_client.operators.id
  use_cognito_provided_values = true
}
