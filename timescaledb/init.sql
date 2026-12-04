CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS telemetry (
    time        timestamptz NOT NULL,   -- device timestamp
    device_id   text        NOT NULL,
    source      text        NOT NULL,   -- fleet | modbus | opcua
    boot        bigint,
    seq         bigint,
    received_at timestamptz NOT NULL,   -- arrival at ingest
    payload     jsonb
);
SELECT create_hypertable('telemetry', by_range('time', INTERVAL '1 hour'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS telemetry_device_time ON telemetry (device_id, time DESC);
SELECT add_retention_policy('telemetry', INTERVAL '7 days', if_not_exists => TRUE);

-- device registry / shadow: lets ingest know which devices must be online after a restart
CREATE TABLE IF NOT EXISTS devices (
    device_id  text PRIMARY KEY,
    source     text NOT NULL,
    first_seen timestamptz NOT NULL DEFAULT now(),
    last_seen  timestamptz
);
