CREATE SCHEMA IF NOT EXISTS v2;
CREATE TABLE IF NOT EXISTS v2.batches (
    query_name text, generation uuid, batch_id bigint,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(query_name,generation,batch_id)
);
CREATE TABLE IF NOT EXISTS v2.deliveries (
    partition_id int, kafka_offset bigint, received timestamptz NOT NULL,
    payload bytea NOT NULL, spark_repeat boolean NOT NULL,
    outcome text NOT NULL CHECK(outcome IN ('accepted','duplicate','invalid','conflict','late','late_conflict')),
    PRIMARY KEY(partition_id,kafka_offset)
);
CREATE OR REPLACE VIEW v2.quarantine AS
    SELECT * FROM v2.deliveries WHERE outcome NOT IN ('accepted','duplicate');
CREATE TABLE IF NOT EXISTS v2.events (
    event_id uuid PRIMARY KEY, order_id uuid NOT NULL, step int NOT NULL CHECK(step BETWEEN 1 AND 5),
    payload jsonb NOT NULL, UNIQUE(order_id,step)
);
CREATE TABLE IF NOT EXISTS v2.orders (
    order_id uuid PRIMARY KEY, step int NOT NULL, status text NOT NULL,
    amount_paise bigint NOT NULL CHECK(amount_paise > 0),
    event_id uuid UNIQUE NOT NULL REFERENCES v2.events
);
