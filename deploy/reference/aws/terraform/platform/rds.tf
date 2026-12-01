# The pipeline's database server (ENVIRONMENT-SETUP.md §3 step 3; HARDENING.md §4.1): RDS for PostgreSQL,
# db.t4g.medium, Multi-AZ, TLS required, point-in-time recovery over recovery_window_days, encrypted under the
# platform key, reachable from the cluster's nodes only. The database, its roles and its layout are made afterwards
# by postgres.sql (INSTALL-AWS.md §3.2); the master password is RDS's own, in Secrets Manager, never in this state.
#
# No PgBouncer: with three nodes the stages' pools fit max_connections. Past that, DEPLOYMENT.md "Postgres under
# load" (the PoC's PgBouncer, deploy/aws/k8s/infra; no reference configuration yet, KNOWN-GAPS.md §8).

resource "aws_db_subnet_group" "this" {
  name       = local.name
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_security_group" "db" {
  name        = "${local.name}-db"
  description = "Postgres from the EKS nodes and pods"
  vpc_id      = aws_vpc.this.id
}

resource "aws_vpc_security_group_ingress_rule" "db_from_nodes" {
  security_group_id            = aws_security_group.db.id
  referenced_security_group_id = aws_eks_cluster.this.vpc_config[0].cluster_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
  description                  = "Postgres from the EKS nodes and pods"
}

resource "aws_db_parameter_group" "this" {
  name   = "${local.name}-pg${var.postgres_version}"
  family = "postgres${var.postgres_version}"

  # TLS only, 1.2 at least: RDS's pg_hba then refuses a connection without it (the hostssl rule of postgres.sql).
  # pending-reboot, as RDS reports them: with immediate, every plan shows a change (2026-12-01). The group is made
  # before the instance, so they hold from its first start.
  parameter {
    name         = "rds.force_ssl"
    value        = "1"
    apply_method = "pending-reboot"
  }
  parameter {
    name         = "ssl_min_protocol_version"
    value        = "TLSv1.2"
    apply_method = "pending-reboot"
  }
  parameter {
    name  = "password_encryption"
    value = "scram-sha-256"
  }
  parameter {
    name         = "max_connections"
    value        = tostring(var.db_max_connections)
    apply_method = "pending-reboot"
  }
  # Connection logging and role and DDL changes (HARDENING.md §4.1), to CloudWatch with the postgresql log; never
  # all or mod statements, whose parameters aren't reviewed for PHI.
  # PostgreSQL 18 takes a list here, not a boolean: what "on" was before 18.
  parameter {
    name  = "log_connections"
    value = "receipt,authentication,authorization"
  }
  parameter {
    name  = "log_disconnections"
    value = "1"
  }
  parameter {
    name  = "log_statement"
    value = "ddl"
  }
  parameter {
    name  = "log_min_duration_statement"
    value = "-1"
  }
}

resource "aws_cloudwatch_log_group" "db" {
  name              = "/aws/rds/instance/${local.name}/postgresql"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.platform.arn
}

resource "aws_db_instance" "this" {
  identifier     = local.name
  engine         = "postgres"
  engine_version = var.postgres_version
  instance_class = var.db_instance_class
  multi_az       = true

  allocated_storage     = var.db_allocated_storage
  max_allocated_storage = var.db_allocated_storage * 4
  storage_type          = "gp3"
  storage_encrypted     = true
  kms_key_id            = aws_kms_key.platform.arn

  db_name                       = null # postgres.sql makes sdh_<pipeline>
  username                      = "sdh_admin"
  manage_master_user_password   = true
  master_user_secret_kms_key_id = aws_kms_key.platform.arn

  db_subnet_group_name   = aws_db_subnet_group.this.name
  vpc_security_group_ids = [aws_security_group.db.id]
  publicly_accessible    = false
  parameter_group_name   = aws_db_parameter_group.this.name
  ca_cert_identifier     = "rds-ca-ecc384-g1"

  # Point-in-time recovery: RDS keeps the base backups and the WAL for this many days.
  backup_retention_period         = var.recovery_window_days
  backup_window                   = "07:00-07:30"
  maintenance_window              = "sun:08:00-sun:09:00"
  copy_tags_to_snapshot           = true
  delete_automated_backups        = false
  deletion_protection             = true
  skip_final_snapshot             = false
  final_snapshot_identifier       = "${local.name}-final"
  auto_minor_version_upgrade      = true
  enabled_cloudwatch_logs_exports = ["postgresql"]

  performance_insights_enabled    = true
  performance_insights_kms_key_id = aws_kms_key.platform.arn

  lifecycle { prevent_destroy = true }
  depends_on = [aws_cloudwatch_log_group.db]
}
