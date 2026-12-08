-- Lays out a pipeline's database again as this release's postgres-layout.sql has it, for a database already laid
-- out a role per stage (postgres.sql since 2026-11-28, or postgres-stage-roles.sql after it): what a release adds to
-- the layout is made, and what is there is left as it is. Since 2026-12-08 that is the pipeline's shared control
-- schema, control_<pipeline>, with the sealing keys' and debug cases' tables (UPGRADES.md §3.8). As a superuser or
-- the managed service's administrator role, with the stages running or not:
--
--   psql "host=$POSTGRES_HOST dbname=postgres sslmode=verify-full" -v pipeline=claims \
--     -f deploy/reference/postgres-relayout.sql
--
-- Nothing is deleted or moved. file-connector's StageRolesIT runs it after postgres.sql.
\set ON_ERROR_STOP on
\set database sdh_:pipeline
\set catalog catalog_:pipeline
\set landing landing_:pipeline
\set splitter splitter_:pipeline
\set convert convert_:pipeline
\set fhir fhir_:pipeline

-- Giving the schema and tables to the catalog role takes SET on it, as in postgres.sql.
SELECT NOT rolsuper AS not_superuser FROM pg_roles WHERE rolname = current_user \gset
\if :not_superuser
GRANT :"catalog", :"landing", :"splitter", :"convert", :"fhir" TO CURRENT_USER WITH SET TRUE, INHERIT FALSE;
\endif

\connect :"database"
\ir postgres-layout.sql
