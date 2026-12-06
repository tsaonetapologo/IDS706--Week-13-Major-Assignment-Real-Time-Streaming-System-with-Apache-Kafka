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
