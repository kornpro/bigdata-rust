CREATE TABLE IF NOT EXISTS event_load_settings (
    id integer PRIMARY KEY CHECK (id = 1),
    partition_count integer NOT NULL CHECK (partition_count > 0)
);

CREATE TABLE IF NOT EXISTS events (
    id text PRIMARY KEY,
    event_key text NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    partition_id integer NOT NULL CHECK (partition_id >= 0)
);

CREATE INDEX IF NOT EXISTS events_partition_idx ON events (partition_id, id);
