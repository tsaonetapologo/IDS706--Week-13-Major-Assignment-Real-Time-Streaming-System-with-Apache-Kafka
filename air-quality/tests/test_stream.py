import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg

import consumer
from consumer import STORE_READING
from producer import SENSORS, make_reading


def test_generator_produces_indefinite_unique_realistic_readings():
    now = datetime(2026, 1, 1, 8, tzinfo=timezone.utc)
    rng = random.Random(42)
    sensor = SENSORS[0]
    previous = sensor[3]
    readings = []
    for second in range(360):
        reading = make_reading(sensor, previous, now + timedelta(seconds=second), rng)
        previous = reading["pm25_ug_m3"]
        readings.append(reading)
    assert len({reading["event_id"] for reading in readings}) == 360
    assert all(reading["observed_at"] and reading["site_type"] for reading in readings)
    assert all(reading["pm25_ug_m3"] > 0 and 20 <= reading["humidity_pct"] <= 95 for reading in readings)
    assert readings[-1]["observed_at"] != readings[0]["observed_at"]


def test_replay_does_not_double_count_minute_aggregate():
    import os

    reading = {
        "event_id": str(uuid.uuid4()),
        "observed_at": "2026-01-01T00:00:30+00:00",
        "sensor_id": "test-sensor",
        "neighborhood": str(uuid.uuid4()),
        "site_type": "test",
        "pm25_ug_m3": 40.0,
        "temperature_c": 20.0,
        "humidity_pct": 50.0,
    }
    with psycopg.connect(os.environ["DATABASE_URL"]) as connection:
        connection.execute(STORE_READING, reading)
        connection.execute(STORE_READING, reading)
        next_reading = dict(reading, event_id=str(uuid.uuid4()), pm25_ug_m3=20.0)
        connection.execute(STORE_READING, next_reading)
        row = connection.execute(
            "SELECT sample_count, pm25_sum, high_reading_count FROM minute_air_quality WHERE neighborhood = %s",
            (reading["neighborhood"],),
        ).fetchone()
        assert row == (2, 60.0, 1)
        connection.rollback()


def test_dashboard_accepts_streamlit_database_secret(monkeypatch):
    import os

    from streamlit.testing.v1 import AppTest

    database_url = os.environ["DATABASE_URL"]
    monkeypatch.delenv("DATABASE_URL")
    app = AppTest.from_file(str(Path(consumer.__file__).with_name("dashboard.py")))
    app.secrets["DATABASE_URL"] = database_url
    app.run(timeout=30)
    assert not app.exception
    assert len(app.metric) == 4
