-- Inside a pipeline's database: the Iceberg catalog's tables, a schema per stage owned by its role, and the grants
-- between them (postgres.sql says why). Included by postgres.sql and postgres-stage-roles.sql, connected to the
-- pipeline's database with the roles' names set; not run on its own. Each statement may run again.
\set landing_schema landing_:pipeline
\set split_schema split_:pipeline
\set convert_schema convert_:pipeline
\set transform_schema transform_:pipeline
\set control_schema control_:pipeline

-- No stage creates anything in public. Postgres 15 and later already refuse it to all but the database's owner.
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO :"landing", :"splitter", :"convert", :"fhir";

-- The Iceberg JDBC catalog's tables, as Iceberg 1.12 makes them (jdbc.schema-version V1), so that no stage needs
-- the right to make them. The catalog finds them and makes nothing.
CREATE TABLE IF NOT EXISTS public.iceberg_tables (
  catalog_name               VARCHAR(255) NOT NULL,
  table_namespace            VARCHAR(255) NOT NULL,
  table_name                 VARCHAR(255) NOT NULL,
  metadata_location          VARCHAR(1000),
  previous_metadata_location VARCHAR(1000),
  iceberg_type               VARCHAR(5),
  PRIMARY KEY (catalog_name, table_namespace, table_name)
);
-- A catalog made before V1 lacks the column, and the stage, not owning the table, couldn't add it.
ALTER TABLE public.iceberg_tables ADD COLUMN IF NOT EXISTS iceberg_type VARCHAR(5);
CREATE TABLE IF NOT EXISTS public.iceberg_namespace_properties (
  catalog_name   VARCHAR(255) NOT NULL,
  namespace      VARCHAR(255) NOT NULL,
  property_key   VARCHAR(255),
  property_value VARCHAR(1000),
  PRIMARY KEY (catalog_name, namespace, property_key)
);
ALTER TABLE public.iceberg_tables OWNER TO :"catalog";
ALTER TABLE public.iceberg_namespace_properties OWNER TO :"catalog";
GRANT SELECT, INSERT, UPDATE, DELETE ON public.iceberg_tables, public.iceberg_namespace_properties
  TO :"landing", :"splitter", :"convert", :"fhir";

-- Row security on the catalog (DESIGN.md (jl); IDENTITY.md §2.3): a JDBC catalog keeps every namespace's tables in
-- the same rows, so without it any stage could repoint another stage's table at other metadata. Every stage may
-- read every row, as it reads the stage before's table; each may add, change or remove only its own tables' rows:
-- the landing node its namespace's, split its split_records and split_access_subjects (the access log's register,
-- ACCESS-LOG.md §5), convert its records, transform its gold namespace's.
-- The names are the reference settings' (deploy/reference/*-application.yml); a pipeline that sets others gives
-- them here: -v catalog_name=, gold_catalog_name=, split_table=, records_table=, landing_namespace=,
-- records_namespace=, gold_namespace=. The catalog role, which owns the tables, isn't held to them.
\if :{?catalog_name}
\else
\set catalog_name sdh
\endif
\if :{?gold_catalog_name}
\else
\set gold_catalog_name sdh-gold
\endif
\if :{?split_table}
\else
\set split_table split_records
\endif
\if :{?records_table}
\else
\set records_table records
\endif
\if :{?landing_namespace}
\else
\set landing_namespace :pipeline '_landing'
\endif
\if :{?records_namespace}
\else
\set records_namespace :pipeline
\endif
\if :{?gold_namespace}
\else
\set gold_namespace :pipeline '_fhir'
\endif
ALTER TABLE public.iceberg_tables ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.iceberg_namespace_properties ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS sdh_read ON public.iceberg_tables;
CREATE POLICY sdh_read ON public.iceberg_tables FOR SELECT USING (true);
DROP POLICY IF EXISTS sdh_landing ON public.iceberg_tables;
CREATE POLICY sdh_landing ON public.iceberg_tables FOR ALL TO :"landing"
  USING (catalog_name = :'catalog_name' AND table_namespace = :'landing_namespace')
  WITH CHECK (catalog_name = :'catalog_name' AND table_namespace = :'landing_namespace');
DROP POLICY IF EXISTS sdh_split ON public.iceberg_tables;
CREATE POLICY sdh_split ON public.iceberg_tables FOR ALL TO :"splitter"
  USING (catalog_name = :'catalog_name' AND table_namespace = :'records_namespace'
         AND table_name IN (:'split_table', 'split_access_subjects'))
  WITH CHECK (catalog_name = :'catalog_name' AND table_namespace = :'records_namespace'
              AND table_name IN (:'split_table', 'split_access_subjects'));
DROP POLICY IF EXISTS sdh_convert ON public.iceberg_tables;
CREATE POLICY sdh_convert ON public.iceberg_tables FOR ALL TO :"convert"
  USING (catalog_name = :'catalog_name' AND table_namespace = :'records_namespace'
         AND table_name = :'records_table')
  WITH CHECK (catalog_name = :'catalog_name' AND table_namespace = :'records_namespace'
              AND table_name = :'records_table');
DROP POLICY IF EXISTS sdh_transform ON public.iceberg_tables;
CREATE POLICY sdh_transform ON public.iceberg_tables FOR ALL TO :"fhir"
  USING (catalog_name = :'gold_catalog_name' AND table_namespace = :'gold_namespace')
  WITH CHECK (catalog_name = :'gold_catalog_name' AND table_namespace = :'gold_namespace');
-- A namespace's properties: split and convert share theirs, and either may make it; neither changes or removes it.
DROP POLICY IF EXISTS sdh_read ON public.iceberg_namespace_properties;
CREATE POLICY sdh_read ON public.iceberg_namespace_properties FOR SELECT USING (true);
DROP POLICY IF EXISTS sdh_landing ON public.iceberg_namespace_properties;
CREATE POLICY sdh_landing ON public.iceberg_namespace_properties FOR ALL TO :"landing"
  USING (catalog_name = :'catalog_name' AND namespace = :'landing_namespace')
  WITH CHECK (catalog_name = :'catalog_name' AND namespace = :'landing_namespace');
DROP POLICY IF EXISTS sdh_records ON public.iceberg_namespace_properties;
CREATE POLICY sdh_records ON public.iceberg_namespace_properties FOR INSERT TO :"splitter", :"convert"
  WITH CHECK (catalog_name = :'catalog_name' AND namespace = :'records_namespace');
DROP POLICY IF EXISTS sdh_transform ON public.iceberg_namespace_properties;
CREATE POLICY sdh_transform ON public.iceberg_namespace_properties FOR ALL TO :"fhir"
  USING (catalog_name = :'gold_catalog_name' AND namespace = :'gold_namespace')
  WITH CHECK (catalog_name = :'gold_catalog_name' AND namespace = :'gold_namespace');

-- A schema per stage, its role's: the stage makes its tables there at startup (registry, leases, checkpoints,
-- failures, control state, the audit journal).
CREATE SCHEMA IF NOT EXISTS :"landing_schema" AUTHORIZATION :"landing";
CREATE SCHEMA IF NOT EXISTS :"split_schema" AUTHORIZATION :"splitter";
CREATE SCHEMA IF NOT EXISTS :"convert_schema" AUTHORIZATION :"convert";
CREATE SCHEMA IF NOT EXISTS :"transform_schema" AUTHORIZATION :"fhir";
ALTER SCHEMA :"landing_schema" OWNER TO :"landing";
ALTER SCHEMA :"split_schema" OWNER TO :"splitter";
ALTER SCHEMA :"convert_schema" OWNER TO :"convert";
ALTER SCHEMA :"transform_schema" OWNER TO :"fhir";

-- The stage before may look into the next stage's schema; the next stage grants it SELECT on stage_item and on four
-- columns of stage_record alone.
GRANT USAGE ON SCHEMA :"convert_schema" TO :"splitter";
GRANT USAGE ON SCHEMA :"transform_schema" TO :"convert";
-- Every stage after the landing node reads its purges, the pipeline's (sdh.maintenance.purges-from); the landing node
-- grants SELECT on sdh_control_purges alone.
GRANT USAGE ON SCHEMA :"landing_schema" TO :"splitter", :"convert", :"fhir";
-- The transform stage's control API gives the access log of the whole pipeline (ACCESS-LOG.md §6.1): it reads every
-- stage's audit journal. A role of its own, marked as the journal's reader and given to the transform stage's role
-- alone, has each other stage's schema; each stage grants it SELECT on its sdh_audit_event and sdh_audit_chain, never
-- the seals, when it makes them (AuditTables). The journal holds no PHI. Made here, not in postgres.sql, so a
-- database laid out before gets it from postgres-relayout.sql too.
\set access_log access_log_:pipeline
SELECT NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'access_log') AS make_access_log \gset
\if :make_access_log
CREATE ROLE :"access_log" NOLOGIN;
\endif
COMMENT ON ROLE :"access_log" IS 'sdh:audit-reader';
GRANT :"access_log" TO :"fhir";
GRANT USAGE ON SCHEMA :"landing_schema", :"split_schema", :"convert_schema" TO :"access_log";
-- The restrictions register's readers (LOCKBOX.md §6.1): the register is in the transform stage's schema, owned by
-- it. A role of its own, marked as the register's reader, has that schema; the transform stage grants it SELECT on
-- sdh_restricted_record and on sdh_restriction's plain columns, never the patient's keys or the sealed Consent, when
-- it makes them (RestrictionRegister). Give it to each gold reader's login (QueueReader, LOCKBOX.md §6.4). The split
-- and convert stages have it too, so their operator views refuse a record a person's restriction holds back (§6.4,
-- LB4; sdh.stage.restrictions-schema). Made here, so a database laid out before gets it from postgres-relayout.sql
-- too.
\set restrictions_reader restrictions_reader_:pipeline
SELECT NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'restrictions_reader') AS make_restrictions_reader \gset
\if :make_restrictions_reader
CREATE ROLE :"restrictions_reader" NOLOGIN;
\endif
COMMENT ON ROLE :"restrictions_reader" IS 'sdh:restrictions-reader';
GRANT USAGE ON SCHEMA :"transform_schema" TO :"restrictions_reader";
GRANT :"restrictions_reader" TO :"splitter", :"convert";

-- The pipeline's shared control schema (sdh.control.shared-schema, control-application.yml): every stage's control
-- API keeps the principals' sealing keys and the debug cases here, so a key registered or a case opened at one stage
-- is known at each (DEBUG-ACCESS.md §13.8). Its tables are made here, as OperatorKeys and DebugCases make them,
-- owned by the catalog role, and every stage reads and writes them; none may create anything in the schema.
CREATE SCHEMA IF NOT EXISTS :"control_schema" AUTHORIZATION :"catalog";
ALTER SCHEMA :"control_schema" OWNER TO :"catalog";
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_operator_keys (
  fingerprint   text        NOT NULL PRIMARY KEY,
  principal     text        NOT NULL,
  public_key    text        NOT NULL,
  registered_by text        NOT NULL,
  registered_at timestamptz NOT NULL,
  expires_at    timestamptz NOT NULL,
  revoked_by    text,
  revoked_at    timestamptz
);
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_debug_cases (
  id            uuid        NOT NULL PRIMARY KEY,
  ticket        text        NOT NULL,
  reason        text        NOT NULL,
  stages        text        NOT NULL,
  items         text        NOT NULL,
  opened_by     text        NOT NULL,
  opened_at     timestamptz NOT NULL,
  approve_by    timestamptz NOT NULL,
  state         text        NOT NULL,
  decided_by    text,
  decided_at    timestamptz,
  review_due    timestamptz,
  reviewed_by   text,
  reviewed_at   timestamptz,
  overdue_noted boolean     NOT NULL,
  waivers       text        NOT NULL,
  closed_by     text,
  closed_at     timestamptz,
  summary       text
);
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_debug_grants (
  id             uuid        NOT NULL PRIMARY KEY,
  case_id        uuid        NOT NULL,
  grantee        text        NOT NULL,
  tier           integer     NOT NULL,
  phase          text        NOT NULL,
  length_minutes integer     NOT NULL,
  requested_by   text        NOT NULL,
  reason         text        NOT NULL,
  requested_at   timestamptz NOT NULL,
  approve_by     timestamptz NOT NULL,
  state          text        NOT NULL,
  decided_by     text,
  decided_at     timestamptz,
  until          timestamptz,
  ended_by       text,
  ended_at       timestamptz,
  read_count     integer     NOT NULL,
  attested_by    text,
  attested_at    timestamptz
);
-- Where the grantee said they would be, and how that stands to the data boundary (DATA-BOUNDARY.md, B5): added where the
-- table was made by an earlier release.
ALTER TABLE :"control_schema".sdh_debug_grants
  ADD COLUMN IF NOT EXISTS location text,
  ADD COLUMN IF NOT EXISTS location_country text,
  ADD COLUMN IF NOT EXISTS location_standing text,
  ADD COLUMN IF NOT EXISTS location_basis text;
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_debug_reads (
  grant_id  uuid        NOT NULL,
  case_id   uuid        NOT NULL,
  operation text        NOT NULL,
  item_id   uuid        NOT NULL,
  seq       bigint,
  read_at   timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_debug_roles (
  case_id   uuid NOT NULL,
  principal text NOT NULL,
  role      text NOT NULL,
  PRIMARY KEY (case_id, principal, role)
);
CREATE INDEX IF NOT EXISTS sdh_debug_grants_case ON :"control_schema".sdh_debug_grants (case_id);
CREATE INDEX IF NOT EXISTS sdh_debug_reads_case ON :"control_schema".sdh_debug_reads (case_id);
ALTER TABLE :"control_schema".sdh_operator_keys OWNER TO :"catalog";
ALTER TABLE :"control_schema".sdh_debug_cases OWNER TO :"catalog";
ALTER TABLE :"control_schema".sdh_debug_grants OWNER TO :"catalog";
ALTER TABLE :"control_schema".sdh_debug_reads OWNER TO :"catalog";
ALTER TABLE :"control_schema".sdh_debug_roles OWNER TO :"catalog";
GRANT USAGE ON SCHEMA :"control_schema" TO :"landing", :"splitter", :"convert", :"fhir";
-- Nothing is deleted: a case, its grants and reads, and a key are kept, ended or revoked, for the audit.
GRANT SELECT, INSERT, UPDATE ON :"control_schema".sdh_operator_keys, :"control_schema".sdh_debug_cases,
  :"control_schema".sdh_debug_grants, :"control_schema".sdh_debug_reads, :"control_schema".sdh_debug_roles
  TO :"landing", :"splitter", :"convert", :"fhir";
-- The stages' accounting counts (docs/PIPELINE-ACCOUNTING.md §10.2): each stage writes its own count of each period,
-- one row a period and stage, in place of its last; every stage reads them all to balance a period. As
-- connector-core's AccountingCounts.ddl makes it. Counts, item IDs and digests only: no PHI.
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_accounting_count (
  period            text        NOT NULL,
  stage             text        NOT NULL,
  counted_at        timestamptz NOT NULL,
  items             bigint      NOT NULL,
  in_units          bigint      NOT NULL,
  passed            bigint      NOT NULL,
  refused           bigint      NOT NULL,
  failed_open       bigint      NOT NULL,
  failed_declined   bigint      NOT NULL,
  failed_superseded bigint      NOT NULL,
  in_progress       bigint      NOT NULL,
  late              bigint      NOT NULL,
  stuck             bigint      NOT NULL,
  totals_pending    bigint      NOT NULL,
  unbalanced        bigint      NOT NULL,
  unsigned_set      bigint      NOT NULL,
  undeclared        bigint      NOT NULL DEFAULT 0,
  mismatched        bigint      NOT NULL DEFAULT 0,
  purged            bigint      NOT NULL DEFAULT 0,
  unbalanced_items  uuid[]      NOT NULL,
  in_digest         bytea       NOT NULL,
  out_digest        bytea       NOT NULL,
  PRIMARY KEY (period, stage)
);
-- The columns of later releases (§14, §10.2), where the table was made before them.
ALTER TABLE :"control_schema".sdh_accounting_count
  ADD COLUMN IF NOT EXISTS undeclared bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS mismatched bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS purged bigint NOT NULL DEFAULT 0;
ALTER TABLE :"control_schema".sdh_accounting_count OWNER TO :"catalog";
GRANT SELECT, INSERT, UPDATE ON :"control_schema".sdh_accounting_count
  TO :"landing", :"splitter", :"convert", :"fhir";

-- Each accounting period's standing once late or closed (docs/PIPELINE-ACCOUNTING.md §12): one row a period, written by
-- the landing node, which closes periods and signs their reports, and read by every stage, which stops counting a
-- closed period and holds its registry rows until it closes. As connector-core's AccountingCloses.ddl makes it.
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_accounting_period (
  period                 text        NOT NULL PRIMARY KEY,
  standing               text        NOT NULL,
  late_at                timestamptz,
  closed_at              timestamptz,
  digest                 text,
  location               text,
  open_failures          bigint      NOT NULL DEFAULT 0,
  unexplained            boolean     NOT NULL DEFAULT false,
  amendments             integer     NOT NULL DEFAULT 0,
  acknowledged_at        timestamptz,
  acknowledged_by        text,
  ticket                 text,
  approved_by            text,
  acknowledgement_digest text
);
-- Added with AC4 (docs/PIPELINE-ACCOUNTING.md §13), for a table made before it.
ALTER TABLE :"control_schema".sdh_accounting_period
  ADD COLUMN IF NOT EXISTS open_failures bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS unexplained boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS amendments integer NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS acknowledged_at timestamptz,
  ADD COLUMN IF NOT EXISTS acknowledged_by text,
  ADD COLUMN IF NOT EXISTS ticket text,
  ADD COLUMN IF NOT EXISTS approved_by text,
  ADD COLUMN IF NOT EXISTS acknowledgement_digest text;
ALTER TABLE :"control_schema".sdh_accounting_period OWNER TO :"catalog";
GRANT SELECT ON :"control_schema".sdh_accounting_period TO :"landing", :"splitter", :"convert", :"fhir";
GRANT INSERT, UPDATE ON :"control_schema".sdh_accounting_period TO :"landing";

-- After a period closes with exceptions (docs/PIPELINE-ACCOUNTING.md §13): each stage with a fail store keeps its
-- failures' changes of the period since the close, and how many of its failures in it are open now, in one
-- transaction; the landing node signs them into the period's amendments and notes which amendment took each. Item
-- IDs, failure numbers and states only: no PHI. As connector-core's AccountingChanges.ddl makes them. A change of a
-- gold record's delivery (§15), from the transform stage, names the record's ID, a keyed hash, in record_id.
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_accounting_change (
  period     text        NOT NULL,
  stage      text        NOT NULL,
  item_id    uuid        NOT NULL,
  seq        bigint      NOT NULL,
  event      integer     NOT NULL,
  at         timestamptz NOT NULL,
  from_state text        NOT NULL,
  to_state   text        NOT NULL,
  amendment  integer,
  record_id  text,
  PRIMARY KEY (period, stage, item_id, seq, event)
);
ALTER TABLE :"control_schema".sdh_accounting_change ADD COLUMN IF NOT EXISTS record_id text;
ALTER TABLE :"control_schema".sdh_accounting_change OWNER TO :"catalog";
GRANT SELECT, INSERT ON :"control_schema".sdh_accounting_change TO :"splitter", :"convert", :"fhir";
GRANT SELECT, UPDATE ON :"control_schema".sdh_accounting_change TO :"landing";
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_accounting_open (
  period     text        NOT NULL,
  stage      text        NOT NULL,
  open       bigint      NOT NULL,
  checked_at timestamptz NOT NULL,
  PRIMARY KEY (period, stage)
);
ALTER TABLE :"control_schema".sdh_accounting_open OWNER TO :"catalog";
GRANT SELECT, INSERT, UPDATE ON :"control_schema".sdh_accounting_open TO :"splitter", :"convert", :"fhir";
GRANT SELECT ON :"control_schema".sdh_accounting_open TO :"landing";
-- What producers declared they sent, for the producer's point, A (docs/PIPELINE-ACCOUNTING.md §14): the landing
-- node keeps each batch and each unit of it (a file a manifest names, a pushed request, an item holding a queue's or
-- table's part), matched to the item it landed as; split reads the documents declared. As connector-core's
-- AccountingDeclared.ddl makes them. Keyed hashes of file references and producers' batch IDs only: no PHI.
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_accounting_batch (
  intake      text        NOT NULL,
  batch       text        NOT NULL,
  form        text        NOT NULL,
  declared_at timestamptz NOT NULL,
  units       bigint,
  documents   bigint,
  arrived     bigint      NOT NULL DEFAULT 0,
  closed_at   timestamptz,
  PRIMARY KEY (intake, batch)
);
CREATE INDEX IF NOT EXISTS sdh_accounting_batch_declared_at
  ON :"control_schema".sdh_accounting_batch (declared_at);
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_accounting_declared (
  intake    text   NOT NULL,
  batch     text   NOT NULL,
  unit      text   NOT NULL,
  item_id   uuid,
  size      bigint,
  sha256    text,
  documents bigint,
  outcome   text   NOT NULL,
  PRIMARY KEY (intake, batch, unit)
);
CREATE INDEX IF NOT EXISTS sdh_accounting_declared_item
  ON :"control_schema".sdh_accounting_declared (item_id);
CREATE INDEX IF NOT EXISTS sdh_accounting_declared_unit
  ON :"control_schema".sdh_accounting_declared (intake, unit);
ALTER TABLE :"control_schema".sdh_accounting_batch OWNER TO :"catalog";
ALTER TABLE :"control_schema".sdh_accounting_declared OWNER TO :"catalog";
GRANT SELECT, INSERT, UPDATE ON :"control_schema".sdh_accounting_batch, :"control_schema".sdh_accounting_declared
  TO :"landing";
GRANT SELECT ON :"control_schema".sdh_accounting_batch, :"control_schema".sdh_accounting_declared TO :"splitter";
-- The buyer's delivery receipts, for point F (docs/PIPELINE-ACCOUNTING.md §15): what the buyer's loader reports its
-- FHIR server did with each gold record, by the record's ID (a keyed hash), one row a change of its outcome, with the
-- server's HTTP status only. The transform stage takes and reads them. As connector-core's AccountingReceipts.ddl
-- makes them.
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_accounting_receipt (
  period    text        NOT NULL,
  record_id text        NOT NULL,
  n         integer     NOT NULL,
  outcome   text        NOT NULL,
  status    integer     NOT NULL,
  at        timestamptz NOT NULL,
  PRIMARY KEY (period, record_id, n)
);
CREATE INDEX IF NOT EXISTS sdh_accounting_receipt_at
  ON :"control_schema".sdh_accounting_receipt (period, at);
ALTER TABLE :"control_schema".sdh_accounting_receipt OWNER TO :"catalog";
GRANT SELECT, INSERT ON :"control_schema".sdh_accounting_receipt TO :"fhir";
-- Where each of the pipeline's processes keeps its data, and the data boundary it runs under (docs/security/
-- DATA-BOUNDARY.md, B6): each stage and control API writes its own row; every stage reads them all, for the location
-- report and to find stages whose boundaries differ. As connector-runtime's LocationLedger.ddl makes it. Hosts,
-- buckets, keys, regions and settings' names only: no PHI.
CREATE TABLE IF NOT EXISTS :"control_schema".sdh_data_location (
  scope        text        NOT NULL,
  part         text        NOT NULL,
  boundary     text        NOT NULL,
  asked_at     timestamptz,
  seen_at      timestamptz NOT NULL,
  destinations text        NOT NULL,
  PRIMARY KEY (scope, part)
);
ALTER TABLE :"control_schema".sdh_data_location OWNER TO :"catalog";
GRANT SELECT, INSERT, UPDATE ON :"control_schema".sdh_data_location
  TO :"landing", :"splitter", :"convert", :"fhir";
