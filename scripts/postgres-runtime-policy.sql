-- SEC-008: PostgreSQL runtime privilege policy.
-- Apply within an explicit transaction using an administrative identity.
-- Required transaction-local settings:
--   clarity.target_database
--   clarity.runtime_role
-- Intended for a newly provisioned, restricted runtime identity.

DO $policy$
DECLARE
    target_database TEXT :=
        current_setting('clarity.target_database', true);

    runtime_role TEXT :=
        current_setting('clarity.runtime_role', true);

    runtime_oid OID;
    relation RECORD;
BEGIN
    IF target_database IS NULL
       OR target_database <> current_database()
       OR (
           target_database <> 'retail_orders'
           AND target_database !~ '^lp_[0-9a-f]{32}$'
       )
    THEN
        RAISE EXCEPTION 'Unauthorized policy database'
            USING ERRCODE = '22023';
    END IF;

    IF runtime_role IS NULL
       OR (
           runtime_role <> 'retail_runtime'
           AND runtime_role !~ '^runtime_[0-9a-f]{32}$'
       )
       OR runtime_role = current_user
    THEN
        RAISE EXCEPTION 'Unauthorized runtime identity'
            USING ERRCODE = '22023';
    END IF;

    SELECT oid INTO runtime_oid
    FROM pg_roles
    WHERE rolname = runtime_role
      AND rolcanlogin
      AND NOT rolsuper
      AND NOT rolcreatedb
      AND NOT rolcreaterole
      AND NOT rolreplication
      AND NOT rolbypassrls
      AND NOT rolinherit;

    IF runtime_oid IS NULL THEN
        RAISE EXCEPTION 'Unsafe runtime role attributes';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_auth_members
        WHERE member = runtime_oid
    ) THEN
        RAISE EXCEPTION 'Unexpected runtime role membership';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_database
        WHERE datname = current_database()
          AND datdba = runtime_oid
    ) THEN
        RAISE EXCEPTION 'Runtime must not own the database';
    END IF;

    IF (
        SELECT count(*)
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public'
          AND c.relkind = 'r'
          AND c.relname IN (
              'processed_events',
              'orders',
              'quarantined_events'
          )
    ) <> 3 THEN
        RAISE EXCEPTION 'Required application tables missing';
    END IF;

    EXECUTE format(
        'REVOKE ALL ON DATABASE %I FROM PUBLIC',
        target_database
    );

    REVOKE ALL ON SCHEMA public FROM PUBLIC;

    REVOKE ALL ON TABLE
        public.processed_events,
        public.orders,
        public.quarantined_events
    FROM PUBLIC;

    IF has_database_privilege(
        runtime_role, target_database, 'CREATE,TEMP'
    ) OR has_schema_privilege(
        runtime_role, 'public', 'CREATE'
    ) THEN
        RAISE EXCEPTION 'Unexpected runtime DDL privileges';
    END IF;

    FOR relation IN
        SELECT c.oid, c.relname, c.relowner
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public'
          AND c.relname IN (
              'processed_events',
              'orders',
              'quarantined_events'
          )
    LOOP
        IF relation.relowner = runtime_oid
           OR has_any_column_privilege(
               runtime_role,
               relation.oid,
               'SELECT,INSERT,UPDATE,REFERENCES'
           )
           OR has_table_privilege(
               runtime_role,
               relation.oid,
               'DELETE,TRUNCATE,TRIGGER,MAINTAIN'
           )
        THEN
            RAISE EXCEPTION
                'Unexpected existing privileges on %',
                relation.relname;
        END IF;
    END LOOP;

    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO %I',
        target_database, runtime_role
    );

    EXECUTE format(
        'GRANT USAGE ON SCHEMA public TO %I',
        runtime_role
    );

    EXECUTE format(
        'GRANT INSERT (event_id, event_type, payload)
         ON public.processed_events TO %I',
        runtime_role
    );

    EXECUTE format(
        'GRANT SELECT (event_id, payload)
         ON public.processed_events TO %I',
        runtime_role
    );

    EXECUTE format(
        'GRANT INSERT (
            order_id,
            source_event_id,
            customer_id,
            currency,
            total_cents
         ) ON public.orders TO %I',
        runtime_role
    );

    EXECUTE format(
        'GRANT SELECT, INSERT
         ON public.quarantined_events TO %I',
        runtime_role
    );
END;
$policy$;
