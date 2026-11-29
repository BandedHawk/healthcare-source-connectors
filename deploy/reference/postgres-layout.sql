-- Inside a pipeline's database: the Iceberg catalog's tables, a schema per stage owned by its role, and the grants
-- between them (postgres.sql says why). Included by postgres.sql and postgres-stage-roles.sql, connected to the
-- pipeline's database with the roles' names set; not run on its own. Each statement may run again.
\set landing_schema landing_:pipeline
\set split_schema split_:pipeline
\set convert_schema convert_:pipeline
\set transform_schema transform_:pipeline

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

-- The stage before may look into the next stage's schema; the next stage grants it SELECT on stage_item alone.
GRANT USAGE ON SCHEMA :"convert_schema" TO :"splitter";
GRANT USAGE ON SCHEMA :"transform_schema" TO :"convert";
-- Every stage after the landing node reads its purges, the pipeline's (sdh.maintenance.purges-from); the landing node
-- grants SELECT on sdh_control_purges alone.
GRANT USAGE ON SCHEMA :"landing_schema" TO :"splitter", :"convert", :"fhir";
