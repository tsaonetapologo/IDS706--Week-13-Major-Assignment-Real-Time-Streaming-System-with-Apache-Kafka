CREATE TABLE readings (
    event_id UUID PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL,
    sensor_id TEXT NOT NULL,
    neighborhood TEXT NOT NULL,
    site_type TEXT NOT NULL,
    pm25_ug_m3 DOUBLE PRECISION NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    humidity_pct DOUBLE PRECISION NOT NULL
);

CREATE INDEX readings_observed_at_idx ON readings (observed_at DESC);

CREATE TABLE minute_air_quality (
    minute TIMESTAMPTZ NOT NULL,
    neighborhood TEXT NOT NULL,
    sample_count BIGINT NOT NULL,
    pm25_sum DOUBLE PRECISION NOT NULL,
    high_reading_count BIGINT NOT NULL,
    PRIMARY KEY (minute, neighborhood)
);

ALTER TABLE readings ENABLE ROW LEVEL SECURITY;
ALTER TABLE minute_air_quality ENABLE ROW LEVEL SECURITY;
