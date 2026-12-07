"""Persist readings and update minute-level statistics before committing offsets."""

import json
import os

import psycopg
from confluent_kafka import Consumer, KafkaError

TOPIC = "air-quality-readings"

# Only a newly inserted event contributes to the aggregate. Both writes share
# one transaction, so replay after a crash cannot double-count a reading.
STORE_READING = """
WITH inserted AS (
    INSERT INTO readings (
        event_id, observed_at, sensor_id, neighborhood, site_type,
        pm25_ug_m3, temperature_c, humidity_pct
    )
    VALUES (
        %(event_id)s, %(observed_at)s, %(sensor_id)s, %(neighborhood)s,
        %(site_type)s, %(pm25_ug_m3)s, %(temperature_c)s, %(humidity_pct)s
    )
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id, observed_at, sensor_id, neighborhood, pm25_ug_m3
), aggregated AS (
    INSERT INTO minute_air_quality (
        minute, neighborhood, sample_count, pm25_sum, high_reading_count
    )
    SELECT date_trunc('minute', observed_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',
           neighborhood, 1, pm25_ug_m3, (pm25_ug_m3 > 35.4)::int
    FROM inserted
    ON CONFLICT (minute, neighborhood) DO UPDATE SET
        sample_count = minute_air_quality.sample_count + EXCLUDED.sample_count,
        pm25_sum = minute_air_quality.pm25_sum + EXCLUDED.pm25_sum,
        high_reading_count = minute_air_quality.high_reading_count + EXCLUDED.high_reading_count
), updated_model AS (
    INSERT INTO sensor_model_state (sensor_id, recent_pm25)
    SELECT sensor_id, ARRAY[pm25_ug_m3] FROM inserted
    ON CONFLICT (sensor_id) DO UPDATE SET recent_pm25 =
        sensor_model_state.recent_pm25[
            GREATEST(1, cardinality(sensor_model_state.recent_pm25) - 19):
        ] || EXCLUDED.recent_pm25
    RETURNING sensor_id, recent_pm25
), stats AS (
    SELECT inserted.event_id, inserted.pm25_ug_m3, history.history_count,
           history.expected_pm25, history.deviation
    FROM inserted
    JOIN updated_model USING (sensor_id)
    CROSS JOIN LATERAL (
        SELECT count(*)::integer AS history_count, avg(value) AS expected_pm25,
               GREATEST(COALESCE(stddev_pop(value), 0), 2.0) AS deviation
        FROM unnest(updated_model.recent_pm25[1:cardinality(updated_model.recent_pm25) - 1]) AS value
    ) AS history
)
INSERT INTO sensor_anomaly_scores (event_id, history_count, expected_pm25, z_score, is_anomaly)
SELECT event_id, history_count,
       CASE WHEN history_count >= 10 THEN expected_pm25 END,
       CASE WHEN history_count >= 10 THEN (pm25_ug_m3 - expected_pm25) / deviation END,
       CASE WHEN history_count >= 10
            THEN abs((pm25_ug_m3 - expected_pm25) / deviation) >= 3.0
            ELSE false END
FROM stats
RETURNING event_id
"""


def store_reading(connection, reading):
    return connection.execute(STORE_READING, reading).fetchone() is not None


def main():
    consumer = Consumer({
        "bootstrap.servers": "kafka:9092",
        "group.id": "air-quality-storage",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    try:
        with psycopg.connect(os.environ["DATABASE_URL"]) as connection:
            while True:
                message = consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(f"Kafka consumer error: {message.error()}")
                reading = json.loads(message.value())
                with connection.transaction():
                    store_reading(connection, reading)
                consumer.commit(message=message, asynchronous=False)
                print(f"Stored {reading['event_id']}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
