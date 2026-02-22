# Processor: NYC Taxi Trip Event Consumer & Aggregator

This module consumes trip events from Kafka, validates them, aggregates events by pickup zone and 1-minute window, and writes metrics to Postgres.

## Overview

- **Input**: JSON events from Kafka topic `trips_raw`
- **Processing**:
  - Validates event schema and data types
  - Rounds pickup_datetime to 1-minute windows
  - Aggregates trip counts by zone and window
- **Output**: Upserted rows in Postgres table `demand_1min`
- **Reliability**: Manual offset commits only after successful DB write

## Running Locally

### Prerequisites

```bash
# Install pipenv
pip install pipenv

# Ensure Postgres is running locally
# psql -h localhost -U postgres
```

### Setup and Run

```bash
cd processor

# Install dependencies
pipenv install

# Run processor with environment variables
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
TOPIC_TRIPS_RAW=trips_raw \
CONSUMER_GROUP=taxi-processor \
POSTGRES_HOST=localhost \
POSTGRES_PORT=5432 \
POSTGRES_DB=taxi_db \
POSTGRES_USER=postgres \
POSTGRES_PASSWORD=password \
pipenv run python app.py
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker addresses |
| `TOPIC_TRIPS_RAW` | `trips_raw` | Kafka topic for raw trip events |
| `CONSUMER_GROUP` | `taxi-processor` | Consumer group ID |
| `POSTGRES_HOST` | `localhost` | Postgres hostname |
| `POSTGRES_PORT` | `5432` | Postgres port |
| `POSTGRES_DB` | `taxi_db` | Database name |
| `POSTGRES_USER` | `postgres` | Database user |
| `POSTGRES_PASSWORD` | `password` | Database password |

## Testing

```bash
cd processor
pipenv install --dev  # if dev dependencies exist
pipenv run python -m unittest discover tests
```

## Docker Build

```bash
cd processor
docker build -t processor:latest .
docker run -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
           -e POSTGRES_HOST=postgres \
           -e POSTGRES_PASSWORD=secret \
           processor:latest
```

## Database Schema

The processor creates the following table automatically:

```sql
CREATE TABLE IF NOT EXISTS demand_1min (
    window_start TIMESTAMP NOT NULL,
    pickup_zone_id INTEGER NOT NULL,
    trip_count INTEGER NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (window_start, pickup_zone_id)
);

CREATE INDEX IF NOT EXISTS idx_demand_1min_window
    ON demand_1min (window_start DESC);
```

## Query Example

```sql
-- Get demand for all zones in the last hour
SELECT window_start, pickup_zone_id, trip_count
FROM demand_1min
WHERE window_start >= NOW() - INTERVAL '1 hour'
ORDER BY window_start DESC, pickup_zone_id;

-- Get top 10 zones by trip count in the current minute
SELECT pickup_zone_id, trip_count
FROM demand_1min
WHERE window_start = date_trunc('minute', NOW())
ORDER BY trip_count DESC
LIMIT 10;
```

## Reliability Notes

- **Idempotency**: Uses PostgreSQL upsert (INSERT ... ON CONFLICT) to handle reprocessing.
- **Offset Management**: Offsets are committed to Kafka only after successful database writes.
- **Validation**: Invalid events are logged and skipped without affecting the pipeline.
- **Aggregation**: Trip counts per (window_start, pickup_zone_id) are cumulative across batches.

## Notes

- The processor uses `confluent-kafka` for event consumption.
- Uses `psycopg2` for Postgres interaction.
- Window rounding supports both ISO format and standard datetime strings.
- Consumer group enables horizontal scaling: multiple processor instances can share the load.
