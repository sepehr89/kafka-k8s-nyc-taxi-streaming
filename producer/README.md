# Producer: NYC Taxi Trip Event Publisher

This module reads NYC taxi trip events from a CSV file (or generates synthetic events) and publishes them to a Kafka topic at a configurable rate.

## Overview

- **Input**: CSV file with columns: `trip_id`, `pickup_datetime`, `pickup_zone_id`, `passenger_count`, `trip_distance`, `payment_type`, `fare_amount`
- **Output**: JSON events published to Kafka topic `trips_raw`
- **Rate**: Configurable via `EVENTS_PER_SEC` environment variable (default: 1 event/sec)
- **Fallback**: If CSV file is not found, generates synthetic events

## Running Locally

### Prerequisites

```bash
# Install pipenv if not already installed
pip install pipenv
```

### Setup and Run

```bash
cd producer

# Install dependencies
pipenv install

# Copy sample data (or create a test CSV)
# Sample CSV format:
# trip_id,pickup_datetime,pickup_zone_id,passenger_count,trip_distance,payment_type,fare_amount
# trip_001,2024-02-21 08:00:00,1,2,5.5,credit,25.50

# Run producer (with environment variables)
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
TOPIC_TRIPS_RAW=trips_raw \
EVENTS_PER_SEC=5 \
CSV_PATH=../sample_data/nyc_taxi_sample.csv \
pipenv run python app.py
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker addresses |
| `TOPIC_TRIPS_RAW` | `trips_raw` | Kafka topic for raw trip events |
| `EVENTS_PER_SEC` | `1` | Event publishing rate |
| `CSV_PATH` | `sample_data/nyc_taxi_sample.csv` | Path to input CSV file |

## Testing

```bash
cd producer
pipenv install --dev  # if dev dependencies exist
pipenv run python -m unittest discover tests
```

## Docker Build

```bash
cd producer
docker build -t producer:latest .
docker run -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
           -e EVENTS_PER_SEC=2 \
           -v /path/to/sample_data:/app/sample_data \
           producer:latest
```

## Event Schema

Each published event has the following JSON structure:

```json
{
  "trip_id": "trip_001",
  "pickup_datetime": "2024-02-21 08:00:00",
  "pickup_zone_id": 42,
  "passenger_count": 2,
  "trip_distance": 5.5,
  "payment_type": "credit",
  "fare_amount": 25.50,
  "timestamp_utc": "2024-02-21T12:34:56.789012"
}
```

## Notes

- The producer uses `confluent-kafka` library for optimal performance.
- Events are published at a rate controlled by `EventRateLimiter` to simulate realistic event flow.
- If the CSV file is missing or unreadable, the producer falls back to generating synthetic events.
- Kafka delivery reports are logged for debugging.
