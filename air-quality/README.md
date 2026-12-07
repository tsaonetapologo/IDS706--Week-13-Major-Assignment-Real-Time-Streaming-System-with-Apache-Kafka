# Live neighborhood air quality

**Public dashboard:** https://dashboardpy-emfeygscsmdajfxob2qrxh.streamlit.app/

Local dashboard: http://localhost:8502.

Five simulated sensors represent roadside, residential, industrial and park
sites. Every second, one sensor emits an event; each sensor's PM2.5 value
depends on its previous value, its location, time-of-day traffic, noise and
occasional spikes. Temperature and humidity also vary together. These are
synthetic values, not measurements or health advice. The generator runs
indefinitely; a sensor reports every five seconds.

## Architecture

```text
Synthetic sensors -> Python producer -> Kafka: air-quality-readings
                                             |
                               air-quality-storage consumer group
                                             |
        PostgreSQL transaction: readings + minute_air_quality + sensor scores/state
                                             |
                            Streamlit dashboard (refreshes every 5 s)
```

Events have a UUID, UTC timestamp, sensor ID, neighborhood, site type,
PM2.5 concentration, temperature and relative humidity. The Kafka message key
is the sensor ID so that readings from the same sensor go to the same partition
and preserve their order. The consumer stores every field in `readings`, and
incrementally maintains the count, PM2.5 sum and count above 35.4 µg/m³ for
each neighborhood and UTC minute in `minute_air_quality`. The dashboard
displays the derived average (sum / count) and high-reading count alongside
the raw measurements.

The consumer commits offsets after the database transaction; an event UUID
primary key and an atomic aggregate update prevent double counting on replay.
Malformed events and storage or delivery errors fail visibly rather than
being silently dropped. This is a single-node demonstration, not a
high-availability Kafka deployment.

## Sequential anomaly detection

The consumer predicts each sensor's next PM2.5 value as the mean of its
previous 20 readings (or the available history after a 10-reading warm-up).
It flags readings whose absolute prediction error is at least three standard
deviations, using a minimum standard deviation of 2 µg/m³ to avoid unstable
scores for nearly constant readings. The dashboard compares observed and
predicted values and marks anomalies.

The model retains up to 21 values per sensor so it can score the current value
against the preceding 20 in one database statement. The window and each event's
score are stored in PostgreSQL in the same transaction as the raw reading and
minute aggregate. Windows therefore
survive restarts, and a replayed event cannot advance the model twice. Scores
are generated for newly consumed events, not retroactively for old readings.
This lightweight model detects unusual changes relative to recent history;
it is not a health alert or a validated air-quality forecast.

## Run locally

Requires Docker with Compose and an internet connection to pull images and
install dependencies into the image. From the repository root:

```sh
docker compose -p air-quality-assignment -f air-quality/docker-compose.yml up --build -d
```

Open http://localhost:8502. It may take a minute for Kafka and the application
to start; readings and aggregates should then update automatically. Leave the
stack running for at least five minutes to demonstrate the continuous stream.
To check the services and watch the row count grow:

```sh
docker compose -p air-quality-assignment -f air-quality/docker-compose.yml ps
docker compose -p air-quality-assignment -f air-quality/docker-compose.yml logs --tail=20 producer consumer
docker compose -p air-quality-assignment -f air-quality/docker-compose.yml exec db \
  psql -U air_quality -d air_quality -c "SELECT count(*) FROM readings; SELECT * FROM minute_air_quality ORDER BY minute DESC LIMIT 10;"
```

To stop without deleting stored data:

```sh
docker compose -p air-quality-assignment -f air-quality/docker-compose.yml down
```

Named volumes preserve the database and Kafka offsets across restarts. Database
initialization scripts run only on a fresh PostgreSQL volume. For an existing
local database created before sequential modeling was added, apply the
idempotent migration once before starting the updated consumer and dashboard:

```sh
docker compose -p air-quality-assignment -f air-quality/docker-compose.yml exec -T db \
  psql -v ON_ERROR_STOP=1 -U air_quality -d air_quality < air-quality/sequential_model.sql
```

If intentionally
starting over, `docker compose -p air-quality-assignment -f air-quality/docker-compose.yml down -v`
deletes this project's Kafka and database data.

## Tests

After starting the stack, run the focused generator and database replay tests:

```sh
docker compose -p air-quality-assignment -f air-quality/docker-compose.yml run --rm --no-deps \
  -v "$PWD/air-quality/tests:/tests:ro" consumer python -m pytest -q -p no:cacheprovider /tests
```

## Public deployment

The dashboard can run on Streamlit Community Cloud using a Supabase Postgres
database, while Kafka, the producer and consumer run on your own computer.
The dashboard remains reachable when the computer is off, but no new readings
arrive until the local services are running again.

1. Create a Supabase project and run `schema.sql`, then
   `sequential_model.sql`, in its SQL editor. For an existing project, run
   only `sequential_model.sql` before deploying the updated code. The tables
   have row-level security enabled with no public
   policies. The pipeline uses a direct PostgreSQL connection, not the Data API.
2. In Supabase's **Connect** dialog, copy the session-pooler connection string
   (IPv4 compatible), replace the password placeholder, and append
   `?sslmode=require`. Percent-encode reserved characters in the password.
3. Store the connection string in an untracked file named `air-quality/.env`:
   `SUPABASE_DATABASE_URL=postgresql://...`. Never commit or share this file.
   For a real deployment, use separate least-privilege database roles for the
   consumer and dashboard instead of the project administrator.
4. From the repository root, start the services against Supabase:

   ```sh
   docker compose --env-file air-quality/.env -p air-quality-assignment \
     -f air-quality/docker-compose.yml -f air-quality/docker-compose.supabase.yml up --build -d
   ```

5. In Streamlit Community Cloud, deploy `air-quality/dashboard.py` from this
   repository with Python 3.12. In advanced settings add a root-level secret
   `DATABASE_URL = "postgresql://..."`, using the Supabase session-pooler
   string. Secrets belong only in the platform's secret settings, not Git.
   The deployed dashboard URL is at the top of this README.

The local-only PostgreSQL configuration uses passwordless trust authentication
and does not publish a database port. It is suitable only for a trusted,
isolated Docker host. The Compose overlay still starts that unused local
database; the consumer and dashboard connect to Supabase instead.

## Outcome and limits

The intended outcome is a steadily growing raw table and live per-minute
aggregates visible on the dashboard. The dashboard's charts show at most 5,000
readings from the last hour; headline metrics are all-time. The high threshold
is a simple illustrative rule, not a regulatory AQI calculation. The
sequential model is illustrative and does not use Apache Flink.
