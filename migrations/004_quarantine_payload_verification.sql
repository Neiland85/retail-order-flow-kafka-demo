BEGIN;

DO $migration$
DECLARE
    target_schema TEXT := current_schema();
BEGIN
    IF target_schema IS NULL
       OR target_schema IN ('pg_catalog', 'information_schema')
       OR target_schema LIKE 'pg_temp_%'
    THEN
        RAISE EXCEPTION 'Invalid quarantine verification schema';
    END IF;

    IF to_regclass(
        format('%I.quarantined_events', target_schema)
    ) IS NULL THEN
        RAISE EXCEPTION 'Durable quarantine is required';
    END IF;

    EXECUTE format($ddl$
        CREATE FUNCTION %1$I.verify_quarantine_payload(
            candidate_group TEXT,
            candidate_topic TEXT,
            candidate_partition INTEGER,
            candidate_offset BIGINT,
            candidate_reason TEXT,
            candidate_payload BYTEA
        )
        RETURNS TABLE(matches BOOLEAN)
        LANGUAGE sql
        STABLE
        SECURITY INVOKER
        SET search_path = pg_catalog, pg_temp
        AS $function$
            SELECT
                q.reason = candidate_reason
                AND q.payload IS NOT DISTINCT FROM candidate_payload
            FROM %1$I.quarantined_events q
            WHERE q.consumer_group = candidate_group
              AND q.topic = candidate_topic
              AND q.partition_id = candidate_partition
              AND q.message_offset = candidate_offset
        $function$
    $ddl$, target_schema);

    EXECUTE format(
        'REVOKE ALL ON FUNCTION
         %I.verify_quarantine_payload(
             TEXT, TEXT, INTEGER, BIGINT, TEXT, BYTEA
         )
         FROM PUBLIC',
        target_schema
    );
END;
$migration$;

COMMIT;
