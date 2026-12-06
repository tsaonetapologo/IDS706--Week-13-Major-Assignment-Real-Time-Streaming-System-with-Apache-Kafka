"""Generate correlated, synthetic neighborhood air-quality measurements."""

import json
import math
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

TOPIC = "air-quality-readings"
SENSORS = (
    ("AQ-01", "Downtown", "roadside", 23.0),
    ("AQ-02", "Riverside", "residential", 12.0),
    ("AQ-03", "Midtown", "roadside", 19.0),
    ("AQ-04", "Hillcrest", "park", 8.0),
    ("AQ-05", "Industrial", "industrial", 27.0),
)


def make_reading(sensor, previous_pm25, now, rng=random):
    sensor_id, neighborhood, site_type, baseline = sensor
    hour = now.hour + now.minute / 60
    rush_hour = 6 * math.exp(-((hour - 8) / 2.5) ** 2)
    rush_hour += 7 * math.exp(-((hour - 17) / 3) ** 2)
    target = baseline + (rush_hour if site_type == "roadside" else rush_hour / 3)
    spike = rng.uniform(12, 25) if rng.random() < 0.02 else 0
    pm25 = max(1.0, 0.8 * previous_pm25 + 0.2 * target + rng.gauss(0, 1.3) + spike)
    temperature = 18 + 5 * math.sin((hour - 8) * math.pi / 12) + rng.gauss(0, 0.7)
    humidity = min(95, max(20, 70 - (temperature - 15) * 1.5 + rng.gauss(0, 3)))
    return {
        "event_id": str(uuid.uuid4()),
        "observed_at": now.isoformat(),
        "sensor_id": sensor_id,
        "neighborhood": neighborhood,
        "site_type": site_type,
        "pm25_ug_m3": round(pm25, 2),
        "temperature_c": round(temperature, 2),
        "humidity_pct": round(humidity, 2),
    }


def main():
    producer = Producer({"bootstrap.servers": "kafka:9092", "acks": "all"})
    previous = {sensor[0]: sensor[3] for sensor in SENSORS}

    def delivered(error, message):
        if error is not None:
            raise RuntimeError(f"Kafka delivery failed: {error}")
        print(f"Produced {message.key().decode()} at offset {message.offset()}")

    index = 0
    while True:
        sensor = SENSORS[index % len(SENSORS)]
        reading = make_reading(sensor, previous[sensor[0]], datetime.now(timezone.utc))
        previous[sensor[0]] = reading["pm25_ug_m3"]
        producer.produce(
            TOPIC,
            key=reading["sensor_id"].encode(),
            value=json.dumps(reading).encode(),
            on_delivery=delivered,
        )
        if producer.flush(30) != 0:
            raise RuntimeError("Kafka delivery timed out")
        index += 1
        time.sleep(1)


if __name__ == "__main__":
    main()
