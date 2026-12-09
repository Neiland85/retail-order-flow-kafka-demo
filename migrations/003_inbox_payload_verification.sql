BEGIN;

DO $migration$
DECLARE
    target_schema TEXT := current_schema();
BEGIN
    IF target_schema IS NULL
       OR target_schema IN ('pg_catalog', 'information_schema')
       OR target_schema LIKE 'pg_temp_%'
    THEN
        RAISE EXCEPTION 'Invalid inbox verification schema';
    END IF;

    IF to_regclass(
        format('%I.processed_events', target_schema)
    ) IS NULL THEN
        RAISE EXCEPTION 'Transactional inbox is required';
    END IF;

    EXECUTE format($ddl$
        CREATE FUNCTION %1$I.verify_inbox_payload(
            candidate_id TEXT,
            candidate_payload JSONB
        )
        RETURNS TABLE(matches BOOLEAN)
        LANGUAGE sql
        STABLE
        SECURITY INVOKER
        SET search_path = pg_catalog, pg_temp
        AS $function$
            SELECT p.payload = candidate_payload
            FROM %1$I.processed_events p
            WHERE p.event_id = candidate_id
        $function$
    $ddl$, target_schema);

    EXECUTE format(
        'REVOKE ALL ON FUNCTION
         %I.verify_inbox_payload(TEXT, JSONB)
         FROM PUBLIC',
        target_schema
    );
END;
$migration$;

COMMIT;
