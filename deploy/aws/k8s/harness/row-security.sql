-- One stage's login tried against the Iceberg catalog's row security (DESIGN.md (jl); deploy/reference/
-- postgres-layout.sql), by row-security.sh, which gives :pipeline and :stage. Which rows are whose is written out
-- here, not read from the policies. Everything is in one transaction, rolled back: nothing it adds, changes or
-- removes is ever another session's to see. Says "ok" or "FAIL" for each, naming tables, never a location.
\set ON_ERROR_STOP on
SET client_min_messages TO notice;
BEGIN;
SET LOCAL lock_timeout = '10s';
SELECT set_config('check.pipeline', :'pipeline', true), set_config('check.stage', :'stage', true) \g /dev/null
DO $$
DECLARE
  p      text := current_setting('check.pipeline');
  stage  text := current_setting('check.stage');
  t      record;
  other  record;
  n      bigint;
  others int := 0;
  denied int := 0;
  tables int := 0;
  bad    text[] := '{}';
  added  boolean;
  -- Whose rows are whose. "there": its stage makes it at startup; split's second only where an access log is kept,
  -- and the harness pipeline has no transform stage. Kept here, since a stage's login may make no temporary table.
  expected jsonb := jsonb_build_array(
    jsonb_build_object('owner', 'landing', 'catalog', 'sdh', 'namespace', p || '_landing', 'name', 'landed_items',
                       'there', true),
    jsonb_build_object('owner', 'splitter', 'catalog', 'sdh', 'namespace', p, 'name', 'split_records', 'there', true),
    jsonb_build_object('owner', 'splitter', 'catalog', 'sdh', 'namespace', p, 'name', 'split_access_subjects',
                       'there', false),
    jsonb_build_object('owner', 'convert', 'catalog', 'sdh', 'namespace', p, 'name', 'records', 'there', true),
    jsonb_build_object('owner', 'fhir', 'catalog', 'sdh-gold', 'namespace', p || '_fhir', 'name', 'bundles',
                       'there', false));
BEGIN
  -- The login itself: its own role, with nothing that passes the policies by.
  IF session_user <> stage || '_' || p OR current_user <> session_user THEN
    bad := bad || format('logged in as %s, acting as %s', session_user, current_user);
  END IF;
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = current_user AND (rolsuper OR rolbypassrls))
     OR pg_has_role(current_user, 'catalog_' || p, 'MEMBER') THEN
    bad := bad || 'the login passes row security by'::text;
  END IF;
  IF NOT row_security_active('public.iceberg_tables')
     OR NOT row_security_active('public.iceberg_namespace_properties') THEN
    bad := bad || 'row security is not active for the login'::text;
  END IF;

  FOR t IN SELECT * FROM jsonb_to_recordset(expected)
      AS e(owner text, catalog text, namespace text, name text, there boolean)
  LOOP
    IF t.there AND NOT EXISTS (SELECT 1 FROM public.iceberg_tables WHERE catalog_name = t.catalog
        AND table_namespace = t.namespace AND table_name = t.name) THEN
      bad := bad || format('no row for %s.%s: its stage has made no table, or it cannot be read', t.namespace, t.name);
    END IF;
    IF t.owner = stage THEN
      -- Its own: added where there is none, changed and removed.
      BEGIN
        INSERT INTO public.iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, iceberg_type)
          VALUES (t.catalog, t.namespace, t.name, 'check', 'TABLE') ON CONFLICT DO NOTHING;
        UPDATE public.iceberg_tables SET previous_metadata_location = metadata_location WHERE catalog_name = t.catalog
          AND table_namespace = t.namespace AND table_name = t.name;
        GET DIAGNOSTICS n = ROW_COUNT;
        IF n <> 1 THEN bad := bad || format('it cannot change its own %s.%s', t.namespace, t.name); END IF;
      EXCEPTION WHEN insufficient_privilege THEN
        bad := bad || format('it is refused its own %s.%s', t.namespace, t.name);
      END;
    ELSE
      -- Another stage's: a row added in its name, and its own row made into it, are both refused.
      added := true;
      BEGIN
        INSERT INTO public.iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, iceberg_type)
          VALUES (t.catalog, t.namespace, t.name, 'check', 'TABLE');
      EXCEPTION WHEN insufficient_privilege THEN added := false; denied := denied + 1;
                WHEN unique_violation THEN NULL;
      END;
      IF added THEN bad := bad || format('it may add %s''s %s.%s', t.owner, t.namespace, t.name); END IF;
    END IF;
  END LOOP;

  -- Every row that isn't its own, whatever it is called: there to read, never to change or remove.
  FOR other IN SELECT i.catalog_name, i.table_namespace, i.table_name FROM public.iceberg_tables i
      WHERE NOT EXISTS (SELECT 1 FROM jsonb_to_recordset(expected)
          AS e(owner text, catalog text, namespace text, name text) WHERE e.owner = stage AND e.catalog = i.catalog_name
        AND e.namespace = i.table_namespace AND (e.name = i.table_name OR stage IN ('landing', 'fhir')))
  LOOP
    others := others + 1;
    UPDATE public.iceberg_tables SET metadata_location = 'check' WHERE catalog_name = other.catalog_name
      AND table_namespace = other.table_namespace AND table_name = other.table_name;
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 0 THEN bad := bad || format('it may repoint %s.%s', other.table_namespace, other.table_name); END IF;
    DELETE FROM public.iceberg_tables WHERE catalog_name = other.catalog_name
      AND table_namespace = other.table_namespace AND table_name = other.table_name;
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 0 THEN bad := bad || format('it may remove %s.%s', other.table_namespace, other.table_name); END IF;
  END LOOP;

  FOR t IN SELECT * FROM jsonb_to_recordset(expected)
      AS e(owner text, catalog text, namespace text, name text, there boolean)
      WHERE e.owner = stage LIMIT 1
  LOOP
    added := true;
    BEGIN
      UPDATE public.iceberg_tables SET table_namespace = 'another' WHERE catalog_name = t.catalog
        AND table_namespace = t.namespace AND table_name = t.name;
    EXCEPTION WHEN insufficient_privilege THEN added := false; denied := denied + 1;
    END;
    IF added THEN bad := bad || 'it may make its own row another namespace''s'::text; END IF;
    DELETE FROM public.iceberg_tables WHERE catalog_name = t.catalog AND table_namespace = t.namespace
      AND table_name = t.name;
    GET DIAGNOSTICS n = ROW_COUNT;
    IF n <> 1 THEN bad := bad || format('it cannot remove its own %s.%s', t.namespace, t.name); END IF;
  END LOOP;

  -- Turning it off is the owner's alone.
  added := true;
  BEGIN
    ALTER TABLE public.iceberg_tables DISABLE ROW LEVEL SECURITY;
  EXCEPTION WHEN insufficient_privilege THEN added := false; denied := denied + 1;
  END;
  IF added THEN bad := bad || 'it may turn row security off'::text; END IF;

  -- The other stages' own tables: none it may write.
  FOR other IN SELECT c.oid, c.relname, s.nspname FROM pg_class c JOIN pg_namespace s ON s.oid = c.relnamespace
      WHERE c.relkind IN ('r', 'p')
        AND s.nspname IN ('landing_' || p, 'split_' || p, 'convert_' || p, 'transform_' || p)
        AND s.nspname <> CASE stage WHEN 'splitter' THEN 'split_' WHEN 'fhir' THEN 'transform_'
                                    ELSE stage || '_' END || p
  LOOP
    tables := tables + 1;
    IF has_table_privilege(other.oid, 'INSERT, UPDATE, DELETE, TRUNCATE')
       OR has_any_column_privilege(other.oid, 'INSERT, UPDATE') THEN
      bad := bad || format('it may write %s.%s', other.nspname, other.relname);
    END IF;
  END LOOP;

  IF others = 0 THEN bad := bad || 'no other stage''s row to try'::text; END IF;
  IF bad = '{}' THEN
    RAISE NOTICE 'ok   %: its own rows only; % others'' rows not to be changed or removed, % attempts refused, % '
      'others'' tables not to be written', stage, others, denied, tables;
  ELSE
    RAISE NOTICE 'FAIL %: %', stage, array_to_string(bad, '; ');
  END IF;
END $$;
ROLLBACK;
