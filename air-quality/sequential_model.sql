CREATE TABLE IF NOT EXISTS sensor_model_state (
    sensor_id TEXT PRIMARY KEY,
    recent_pm25 DOUBLE PRECISION[] NOT NULL
);

CREATE TABLE IF NOT EXISTS sensor_anomaly_scores (
    event_id UUID PRIMARY KEY REFERENCES readings (event_id),
    history_count INTEGER NOT NULL,
    expected_pm25 DOUBLE PRECISION,
    z_score DOUBLE PRECISION,
    is_anomaly BOOLEAN NOT NULL
);

ALTER TABLE sensor_model_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE sensor_anomaly_scores ENABLE ROW LEVEL SECURITY;
