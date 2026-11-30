CREATE TABLE batches (
    id bigserial PRIMARY KEY,
    carrier_id text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'done', 'failed')),
    event_count integer NOT NULL DEFAULT 0,
    events_payload jsonb
);

CREATE TABLE events (
    id bigserial PRIMARY KEY,
    batch_id bigint NOT NULL REFERENCES batches (id),
    unit_id text NOT NULL,
    event_type text NOT NULL,
    ts timestamptz NOT NULL,
    payload jsonb NOT NULL
        CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX events_batch_id_idx ON events (batch_id);
CREATE INDEX events_unit_ts_idx ON events (unit_id, ts DESC);

COMMENT ON COLUMN batches.received_at IS
    'Server ingest time (timestamptz, UTC). Set by now(), not by the client.';
COMMENT ON COLUMN events.ts IS
    'Carrier event time (timestamptz). Required, stored in UTC.';
COMMENT ON COLUMN events.payload IS
    'Opaque JSON object stored as jsonb. Root must be an object, not array/scalar/null.';
