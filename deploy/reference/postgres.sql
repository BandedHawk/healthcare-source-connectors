-- A pipeline's own database, which only its stages may connect to (README.md here; HIPAA-OPERATIONS.md §2.8),
-- with a login role per stage that reaches its own tables and nothing else of the others' (IDENTITY.md §2.3):
--
--   - Each stage's tables are in a schema of its own, which its role owns and the stage fills at startup. The
--     landing node's are in landing_<pipeline>, by its lease table's name (landing-application.yml).
--   - The Iceberg JDBC catalog's two tables are made here, in public, owned by the catalog role, which no one logs
--     in as. Every stage reads and writes them: a JDBC catalog keeps every namespace in the same tables, so it
--     can't keep one stage's tables from another's, nor one pipeline from another inside a database (SANDBOX.md,
--     "Not yet as in production"). A database each keeps pipelines apart; the refusal across databases is tried by
--     file-connector's PipelineIsolationIT.
--   - The stage before reads one table and a part of another of the next stage's: split reads convert's
--     stage_item, and convert reads transform's, for items whose end it should send again; and of stage_record the
--     columns stage, item_id, record_id and state, to know when a file its compaction replaced was taken up. It has
--     USAGE on that schema here, and the next stage grants it SELECT on those when it makes the tables
--     (StageRegistry). Nothing else of the schema is granted.
--   - No stage may create schemas, or anything in public.
--
-- Run it as a superuser, or as a managed service's administrator role that may act as each role it makes:
--
--   psql "host=$POSTGRES_HOST dbname=postgres sslmode=verify-full" -v pipeline=claims -f deploy/reference/postgres.sql
--
-- Then give each login role its password from the secret store, for example with psql's \password, never in a
-- file. The server takes connections over TLS only: in pg_hba.conf, hostssl lines and no host lines (PostgresTlsIT
-- runs with that). A database laid out before 2026-11-28, with every stage acting as the catalog role, is changed
-- to this by postgres-stage-roles.sql (UPGRADES.md §3.6). file-connector's StageRolesIT runs this file.
\set ON_ERROR_STOP on
\set database sdh_:pipeline
\set catalog catalog_:pipeline
\set landing landing_:pipeline
\set splitter splitter_:pipeline
\set convert convert_:pipeline
\set fhir fhir_:pipeline

CREATE ROLE :"catalog" NOLOGIN;
CREATE ROLE :"landing" LOGIN;
CREATE ROLE :"splitter" LOGIN;
CREATE ROLE :"convert" LOGIN;
CREATE ROLE :"fhir" LOGIN;

-- Giving the database, schemas and tables to these roles takes SET on each. A superuser has it; a managed
-- service's administrator may not: on RDS for PostgreSQL (18.3, 2026-12-01) CREATE ROLE grants the new role to
-- its maker not at all, so createrole_self_grant has nothing to act on, but the administrator may grant itself
-- SET (INSTALL-AWS.md §3.2).
SELECT NOT rolsuper AS not_superuser FROM pg_roles WHERE rolname = current_user \gset
\if :not_superuser
GRANT :"catalog", :"landing", :"splitter", :"convert", :"fhir" TO CURRENT_USER WITH SET TRUE, INHERIT FALSE;
\endif

CREATE DATABASE :"database" OWNER :"catalog";
REVOKE ALL ON DATABASE :"database" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"database" TO :"landing", :"splitter", :"convert", :"fhir";
-- Unqualified names (the Iceberg catalog's) are public's alone, never a schema named as the role.
ALTER ROLE :"landing" IN DATABASE :"database" SET search_path = public;
ALTER ROLE :"splitter" IN DATABASE :"database" SET search_path = public;
ALTER ROLE :"convert" IN DATABASE :"database" SET search_path = public;
ALTER ROLE :"fhir" IN DATABASE :"database" SET search_path = public;

\connect :"database"
\ir postgres-layout.sql
