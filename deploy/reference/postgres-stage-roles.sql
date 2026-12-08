-- Changes a pipeline's database laid out by postgres.sql before 2026-11-28, where every stage's login role acted
-- as the catalog role, to a role per stage reaching its own tables only (postgres.sql; UPGRADES.md §3.6).
--
-- Before it: stop every stage of the pipeline (scale each to 0), take a backup (HIPAA-OPERATIONS.md §7), and
-- deploy the release whose settings name each stage's lease table in its own schema (deploy/reference/*.yml,
-- sdh.lease.jdbc.table). Then, as a superuser or the managed service's administrator role:
--
--   psql "host=$POSTGRES_HOST dbname=postgres sslmode=verify-full" -v pipeline=claims \
--     -f deploy/reference/postgres-stage-roles.sql
--
-- and start the stages again. Nothing is deleted. The landing node's tables move from public to its own schema; a
-- table already there by the same name (a landing node whose lease table was named there already) stays in public,
-- owned by the catalog role and no longer reached by any stage. Every table in a stage's schema becomes its
-- role's. Each stage grants the stage before it SELECT on its stage_item, and on the four columns of its
-- stage_record that say which records it took up, when it starts; this grants them at once too.
\set ON_ERROR_STOP on
\set database sdh_:pipeline
\set catalog catalog_:pipeline
\set landing landing_:pipeline
\set splitter splitter_:pipeline
\set convert convert_:pipeline
\set fhir fhir_:pipeline

-- The stages no longer act as the catalog role.
ALTER ROLE :"landing" RESET role;
ALTER ROLE :"splitter" RESET role;
ALTER ROLE :"convert" RESET role;
ALTER ROLE :"fhir" RESET role;
REVOKE :"catalog" FROM :"landing", :"splitter", :"convert", :"fhir";
ALTER ROLE :"landing" IN DATABASE :"database" SET search_path = public;
ALTER ROLE :"splitter" IN DATABASE :"database" SET search_path = public;
ALTER ROLE :"convert" IN DATABASE :"database" SET search_path = public;
ALTER ROLE :"fhir" IN DATABASE :"database" SET search_path = public;

\connect :"database"
\ir postgres-layout.sql

-- The landing node's tables, which it kept beside its lease table in public, move to its own schema. ALTER TABLE
-- ... SET SCHEMA takes their indexes and sequences with them.
SELECT format('ALTER TABLE public.%I SET SCHEMA %I', t.tablename, :'landing_schema')
  FROM pg_tables t
 WHERE t.schemaname = 'public'
   AND t.tablename NOT IN ('iceberg_tables', 'iceberg_namespace_properties')
   AND NOT EXISTS (SELECT 1 FROM pg_tables o WHERE o.schemaname = :'landing_schema' AND o.tablename = t.tablename)
\gexec

-- Each stage's tables become its role's, and with them their indexes and sequences.
SELECT format('ALTER TABLE %I.%I OWNER TO %I', t.schemaname, t.tablename, s.owner)
  FROM pg_tables t
  JOIN (VALUES (:'landing_schema', :'landing'), (:'split_schema', :'splitter'), (:'convert_schema', :'convert'),
               (:'transform_schema', :'fhir')) AS s (schema, owner)
    ON s.schema = t.schemaname
\gexec

-- What each stage would grant the others at its next start: the stage before, its stage_item; the stages after the
-- landing node, its purges.
SELECT format('GRANT SELECT ON %I.%I TO %I', s.schema, s.tablename, s.reader)
  FROM (VALUES (:'convert_schema', 'stage_item', :'splitter'), (:'transform_schema', 'stage_item', :'convert'),
               (:'landing_schema', 'sdh_control_purges', :'splitter'),
               (:'landing_schema', 'sdh_control_purges', :'convert'),
               (:'landing_schema', 'sdh_control_purges', :'fhir')) AS s (schema, tablename, reader)
 WHERE to_regclass(format('%I.%I', s.schema, s.tablename)) IS NOT NULL
\gexec

-- And of the next stage's stage_record, which records it took up, for the files compaction replaced (DESIGN.md
-- (hk), (hz)); no other column.
SELECT format('GRANT SELECT (stage, item_id, record_id, state) ON %I.stage_record TO %I', s.schema, s.reader)
  FROM (VALUES (:'convert_schema', :'splitter'), (:'transform_schema', :'convert')) AS s (schema, reader)
 WHERE to_regclass(format('%I.stage_record', s.schema)) IS NOT NULL
\gexec
