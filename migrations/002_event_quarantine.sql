BEGIN;

CREATE TABLE quarantined_events (
    consumer_group TEXT NOT NULL
        CHECK (char_length(consumer_group) BETWEEN 1 AND 255),

    topic TEXT NOT NULL
        CHECK (char_length(topic) BETWEEN 1 AND 249),

    partition_id INTEGER NOT NULL
        CHECK (partition_id >= 0),

    message_offset BIGINT NOT NULL
        CHECK (message_offset >= 0),

    reason TEXT NOT NULL
        CHECK (reason IN (
            'invalid_payload',
            'event_identity_conflict'
        )),

    payload BYTEA
        CHECK (octet_length(payload) <= 1048576),

    quarantined_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (
        consumer_group,
        topic,
        partition_id,
        message_offset
    )
);

COMMIT;
