-- SEC-007: controlled historical payload verification.
-- Apply after migrations 003 and 004 and the runtime policy.
-- Execute in an explicit administrative transaction.

DO $policy$
DECLARE
    target_database TEXT :=
        current_setting('clarity.target_database', true);

    runtime_role TEXT :=
        current_setting('clarity.runtime_role', true);

    verifier_role TEXT :=
        current_setting('clarity.verifier_role', true);

    runtime_oid OID;
    verifier_oid OID;
    fn RECORD;
BEGIN
    IF target_database IS NULL
       OR target_database <> current_database()
       OR runtime_role IS NULL
       OR verifier_role IS NULL
       OR NOT (
           (
               target_database = 'retail_orders'
               AND runtime_role = 'retail_runtime'
               AND verifier_role = 'retail_payload_verifier'
           )
           OR (
               target_database ~ '^lp_[0-9a-f]{32}$'
               AND runtime_role =
                   'runtime_' || substring(target_database FROM 4)
               AND verifier_role =
                   'verifier_' || substring(target_database FROM 4)
           )
       )
    THEN
        RAISE EXCEPTION 'Unauthorized payload policy target'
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

    SELECT oid INTO verifier_oid
    FROM pg_roles
    WHERE rolname = verifier_role
      AND NOT rolcanlogin
      AND NOT rolsuper
      AND NOT rolcreatedb
      AND NOT rolcreaterole
      AND NOT rolreplication
      AND NOT rolbypassrls
      AND NOT rolinherit;

    IF runtime_oid IS NULL
       OR verifier_oid IS NULL
       OR runtime_oid = verifier_oid
    THEN
        RAISE EXCEPTION 'Unsafe payload policy identities';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_auth_members
        WHERE member IN (runtime_oid, verifier_oid)
           OR roleid = verifier_oid
    ) THEN
        RAISE EXCEPTION 'Unexpected role membership';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_database
        WHERE datname = current_database()
          AND datdba IN (runtime_oid, verifier_oid)
    ) THEN
        RAISE EXCEPTION 'Unexpected database ownership';
    END IF;

    IF has_schema_privilege(
        verifier_role, 'public', 'CREATE'
    ) OR has_schema_privilege(
        runtime_role, 'public', 'CREATE'
    ) THEN
        RAISE EXCEPTION 'Unexpected schema creation permission';
    END IF;

    IF (
        SELECT count(*)
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = 'public'
          AND p.oid IN (
              to_regprocedure(
                  'public.verify_inbox_payload(text,jsonb)'
              ),
              to_regprocedure(
                  'public.verify_quarantine_payload(text,text,integer,bigint,text,bytea)'
              )
          )
    ) <> 2 THEN
        RAISE EXCEPTION 'Required verification functions missing';
    END IF;

    FOR fn IN
        SELECT p.*
        FROM pg_proc p
        WHERE p.oid IN (
            to_regprocedure(
                'public.verify_inbox_payload(text,jsonb)'
            ),
            to_regprocedure(
                'public.verify_quarantine_payload(text,text,integer,bigint,text,bytea)'
            )
        )
    LOOP
        IF fn.prosecdef
           OR fn.provolatile <> 's'
           OR fn.proconfig IS DISTINCT FROM
              ARRAY['search_path=pg_catalog, pg_temp']::TEXT[]
           OR pg_get_userbyid(fn.proowner) <> current_user
        THEN
            RAISE EXCEPTION 'Unexpected verification function state';
        END IF;

        IF EXISTS (
            SELECT 1
            FROM aclexplode(
                COALESCE(
                    fn.proacl,
                    acldefault('f', fn.proowner)
                )
            ) a
            WHERE a.grantee <> fn.proowner
              AND a.privilege_type = 'EXECUTE'
        ) THEN
            RAISE EXCEPTION 'Unexpected existing function grant';
        END IF;
    END LOOP;

    EXECUTE format(
        'GRANT USAGE ON SCHEMA public TO %I',
        verifier_role
    );

    EXECUTE format(
        'GRANT SELECT (event_id, payload)
         ON public.processed_events TO %I',
        verifier_role
    );

    EXECUTE format(
        'GRANT SELECT (
            consumer_group, topic, partition_id,
            message_offset, reason, payload
         )
         ON public.quarantined_events TO %I',
        verifier_role
    );

    EXECUTE format(
        'ALTER FUNCTION public.verify_inbox_payload(TEXT, JSONB)
         OWNER TO %I',
        verifier_role
    );

    EXECUTE format(
        'ALTER FUNCTION public.verify_quarantine_payload(
            TEXT, TEXT, INTEGER, BIGINT, TEXT, BYTEA
         ) OWNER TO %I',
        verifier_role
    );

    ALTER FUNCTION
        public.verify_inbox_payload(TEXT, JSONB)
        SECURITY DEFINER;

    ALTER FUNCTION
        public.verify_quarantine_payload(
            TEXT, TEXT, INTEGER, BIGINT, TEXT, BYTEA
        )
        SECURITY DEFINER;

    REVOKE ALL ON FUNCTION
        public.verify_inbox_payload(TEXT, JSONB)
        FROM PUBLIC;

    REVOKE ALL ON FUNCTION
        public.verify_quarantine_payload(
            TEXT, TEXT, INTEGER, BIGINT, TEXT, BYTEA
        )
        FROM PUBLIC;

    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION
         public.verify_inbox_payload(TEXT, JSONB)
         TO %I',
        runtime_role
    );

    EXECUTE format(
        'GRANT EXECUTE ON FUNCTION
         public.verify_quarantine_payload(
             TEXT, TEXT, INTEGER, BIGINT, TEXT, BYTEA
         ) TO %I',
        runtime_role
    );

    EXECUTE format(
        'REVOKE SELECT (payload)
         ON public.processed_events FROM %I',
        runtime_role
    );

    EXECUTE format(
        'REVOKE SELECT
         ON public.quarantined_events FROM %I',
        runtime_role
    );

    EXECUTE format(
        'GRANT SELECT (
            consumer_group, topic, partition_id,
            message_offset, reason, quarantined_at
         )
         ON public.quarantined_events TO %I',
        runtime_role
    );

    IF has_column_privilege(
        runtime_role, 'public.processed_events',
        'payload', 'SELECT'
    ) OR has_column_privilege(
        runtime_role, 'public.quarantined_events',
        'payload', 'SELECT'
    ) THEN
        RAISE EXCEPTION 'Direct payload access remains enabled';
    END IF;

    IF pg_has_role(
        runtime_role, verifier_role, 'SET'
    ) THEN
        RAISE EXCEPTION 'Runtime can assume verifier identity';
    END IF;

    IF NOT has_function_privilege(
        runtime_role,
        'public.verify_inbox_payload(text,jsonb)',
        'EXECUTE'
    ) OR NOT has_function_privilege(
        runtime_role,
        'public.verify_quarantine_payload(text,text,integer,bigint,text,bytea)',
        'EXECUTE'
    ) THEN
        RAISE EXCEPTION 'Required verification permission missing';
    END IF;
END;
$policy$;
