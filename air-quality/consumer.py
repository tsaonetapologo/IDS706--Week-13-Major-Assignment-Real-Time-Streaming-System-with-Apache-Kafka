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
    RETURNING observed_at, neighborhood, pm25_ug_m3
)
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
"""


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
                    connection.execute(STORE_READING, reading)
                consumer.commit(message=message, asynchronous=False)
                print(f"Stored {reading['event_id']}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
