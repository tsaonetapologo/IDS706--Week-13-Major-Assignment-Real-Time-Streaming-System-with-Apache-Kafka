import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg

import consumer
from consumer import STORE_READING, store_reading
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


def test_sequential_scores_survive_replay_without_changing_history():
    import os

    sensor_id = str(uuid.uuid4())
    reading = {
        "observed_at": "2026-01-01T00:00:30+00:00",
        "sensor_id": sensor_id,
        "neighborhood": str(uuid.uuid4()),
        "site_type": "test",
        "pm25_ug_m3": 10.0,
        "temperature_c": 20.0,
        "humidity_pct": 50.0,
    }
    with psycopg.connect(os.environ["DATABASE_URL"]) as connection:
        for _ in range(10):
            event = dict(reading, event_id=str(uuid.uuid4()))
            assert store_reading(connection, event)
        warmup = connection.execute(
            "SELECT history_count, expected_pm25, z_score, is_anomaly "
            "FROM sensor_anomaly_scores WHERE event_id = %s",
            (event["event_id"],),
        ).fetchone()
        assert warmup == (9, None, None, False)
        spike = dict(reading, event_id=str(uuid.uuid4()), pm25_ug_m3=16.0)
        assert store_reading(connection, spike)
        assert not store_reading(connection, spike)
        row = connection.execute(
            "SELECT history_count, expected_pm25, z_score, is_anomaly "
            "FROM sensor_anomaly_scores WHERE event_id = %s",
            (spike["event_id"],),
        ).fetchone()
        assert row == (10, 10.0, 3.0, True)
        history = connection.execute(
            "SELECT recent_pm25 FROM sensor_model_state WHERE sensor_id = %s",
            (sensor_id,),
        ).fetchone()[0]
        assert history == [10.0] * 10 + [16.0]
        for value in range(21):
            event = dict(reading, event_id=str(uuid.uuid4()), pm25_ug_m3=float(value))
            assert store_reading(connection, event)
        history = connection.execute(
            "SELECT recent_pm25 FROM sensor_model_state WHERE sensor_id = %s",
            (sensor_id,),
        ).fetchone()[0]
        assert history == [float(value) for value in range(21)]

        other_sensor = str(uuid.uuid4())
        for value in [0.0, 10.0] * 5:
            event = dict(reading, sensor_id=other_sensor, event_id=str(uuid.uuid4()), pm25_ug_m3=value)
            assert store_reading(connection, event)
        event = dict(reading, sensor_id=other_sensor, event_id=str(uuid.uuid4()), pm25_ug_m3=20.0)
        assert store_reading(connection, event)
        row = connection.execute(
            "SELECT expected_pm25, z_score, is_anomaly FROM sensor_anomaly_scores WHERE event_id = %s",
            (event["event_id"],),
        ).fetchone()
        assert row == (5.0, 3.0, True)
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


def test_dashboard_displays_scored_sensor_history():
    import os

    from streamlit.testing.v1 import AppTest

    sensor_id = str(uuid.uuid4())
    neighborhood = str(uuid.uuid4())
    event_ids = []
    with psycopg.connect(os.environ["DATABASE_URL"]) as connection:
        try:
            now = datetime.now(timezone.utc)
            for index in range(11):
                event_id = str(uuid.uuid4())
                event_ids.append(event_id)
                store_reading(connection, {
                    "event_id": event_id,
                    "observed_at": (now + timedelta(seconds=index)).isoformat(),
                    "sensor_id": sensor_id,
                    "neighborhood": neighborhood,
                    "site_type": "test",
                    "pm25_ug_m3": 16.0 if index == 10 else 10.0,
                    "temperature_c": 20.0,
                    "humidity_pct": 50.0,
                })
            connection.commit()
            app = AppTest.from_file(str(Path(consumer.__file__).with_name("dashboard.py")))
            app.run(timeout=30)
            assert not app.exception
            app.selectbox[0].set_value(sensor_id).run(timeout=30)
            assert not app.exception
            assert len(app.get("arrow_vega_lite_chart")) == 4
            assert any("Anomalies in the last hour:" in item.value for item in app.markdown)
        finally:
            connection.rollback()
            connection.execute(
                "DELETE FROM sensor_anomaly_scores WHERE event_id = ANY(%s::uuid[])",
                (event_ids,),
            )
            connection.execute("DELETE FROM readings WHERE event_id = ANY(%s::uuid[])", (event_ids,))
            connection.execute("DELETE FROM sensor_model_state WHERE sensor_id = %s", (sensor_id,))
            connection.execute("DELETE FROM minute_air_quality WHERE neighborhood = %s", (neighborhood,))
            connection.commit()
