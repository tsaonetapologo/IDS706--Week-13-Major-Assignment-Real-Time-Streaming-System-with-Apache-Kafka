# Live neighborhood air quality

**Dashboard URL:** No public deployment has been provisioned yet. Locally:
http://localhost:8502.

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
                     PostgreSQL transaction: readings + minute_air_quality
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
initialization scripts run only on a fresh PostgreSQL volume. If intentionally
starting over, `docker compose -p air-quality-assignment -f air-quality/docker-compose.yml down -v`
deletes this project's Kafka and database data.

## Tests

After starting the stack, run the focused generator and database replay tests:

```sh
docker compose -p air-quality-assignment -f air-quality/docker-compose.yml run --rm --no-deps \
  -v "$PWD/air-quality/tests:/tests:ro" consumer python -m pytest -q -p no:cacheprovider /tests
```

## Public deployment

The assignment requires a publicly reachable URL, which local Docker alone
does not provide. Deploy the stack on a persistent host with Docker; terminate
HTTPS at a reverse proxy that forwards to `127.0.0.1:8502`, then replace the
URL at the top of both READMEs with the actual public URL. Keep the host and
producer running for the demonstration. The sample PostgreSQL configuration
uses passwordless trust authentication and does not publish a database port;
it is suitable only for a trusted, isolated Docker host. Before a public or
shared deployment, configure database authentication and network isolation,
protect any credentials outside the repository, and secure the host and proxy.

## Outcome and limits

The intended outcome is a steadily growing raw table and live per-minute
aggregates visible on the dashboard. The dashboard's charts show at most 5,000
readings from the last hour; headline metrics are all-time. The high threshold
is a simple illustrative rule, not a regulatory AQI calculation. No Flink or
sequential prediction extension is claimed.
