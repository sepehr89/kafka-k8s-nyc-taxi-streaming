# Kafka + Kubernetes + NYC Taxi Streaming Pipeline

A production-ready streaming data pipeline that replays NYC taxi trip events through Kafka, validates and aggregates them, and writes minute-level demand metrics to PostgreSQL. Deploy locally with kind (Kubernetes in Docker) with infrastructure running on Docker Compose.

## Overview

This repository demonstrates a modern event-driven architecture for real-time data processing:

- **Producer**: Reads NYC taxi trip CSV or generates synthetic events, publishes to Kafka `trips_raw` topic
- **Processor**: Consumes raw events, validates schema, routes failures to DLQ/retry topics, aggregates by zone and 1-minute window with idempotent writes
- **Storage**: Writes minute-level demand metrics (trip counts per zone) to PostgreSQL using idempotent overwrites
- **Orchestration**: Applications run on Kubernetes (kind); infrastructure (Kafka, PostgreSQL) runs via Docker Compose on the host

```
┌─────────────────────────────────────────────────────────┐
│  Docker Compose (Host): Kafka, PostgreSQL, Zookeeper   │
├─────────────────────────────────────────────────────────┤
│                    host.docker.internal                 │
│              (accessible from kind pods)                │
└────────────────────┬────────────────────────────────────┘
                     │
        ┌────────────┴────────────┐
        │                         │
┌───────▼─────────┐      ┌────────▼──────────┐
│    Producer     │      │    Processor      │
│  (in kind pod)  │──┬──>│  (in kind pod)    │
└─────────────────┘  │   └────────┬──────────┘
                     │            │
                  Kafka Topics:    │
                  - trips_raw      │
                  - trips_retry    │
                  - trips_dlq      │
                     │            │
                     └────────────┴──────> PostgreSQL (host via docker-compose)
                                          demand_1min table (idempotent overwrites)
```

For a more detailed architecture description, see [docs/architecture.md](docs/architecture.md).

## Architecture

### Infrastructure Deployment Model

**Local Development (Recommended):**
- **Kafka + Zookeeper + PostgreSQL**: Docker Compose running on host machine
- **Producer + Processor**: Kubernetes (kind cluster) with images built locally
- **Networking**: kind pods connect to host services via `host.docker.internal` (macOS/Windows) or gateway IP (Linux)
- **Benefits**: Fast iteration, reproducible, no Helm learning curve, easy to inspect with Docker commands

### Components

1. **Kafka**: Message broker for trip events
   - Topics: 
     - `trips_raw`: Raw trip events
     - `trips_retry_10s`: Transient errors (auto-retry up to 5 times)
     - `trips_dlq`: Validation failures (dead-letter queue)
   - Deployed via Docker Compose (Confluent image)

2. **Producer**: Event source (runs in kind pod)
   - Reads from `sample_data/nyc_taxi_sample.csv` (CSV columns: trip_id, pickup_datetime, pickup_zone_id, passenger_count, trip_distance, payment_type, fare_amount)
   - Falls back to synthetic event generation if CSV unavailable
   - Publishes ~2 events/sec by default (configurable)

3. **Processor**: Event consumer & aggregator (runs in kind pod)
   - Consumes from `trips_raw` and `trips_retry_10s` with consumer group `taxi-processor`
   - **Validation**: Checks event schema and data types
     - Invalid → publish to `trips_dlq` (dead-letter queue)
     - Transient failure → publish to `trips_retry_10s` with metadata
   - **Aggregation**: Groups trips by (window_start, pickup_zone_id) per 1-minute window
   - **Idempotent writes**: Uses in-memory windowed aggregation with periodic overwrite flushes (not increments)
   - **Offset commit**: Only commits after successful DB write or successful DLQ/retry publish
   - **Observability**: Logs counters for valid, invalid, processed, DLQ, retry events

4. **PostgreSQL**: Metrics storage
   - Table: `demand_1min(window_start, pickup_zone_id, trip_count, updated_at)`
   - Deployed via Docker Compose (Bitnami image)
   - Idempotent upsert: `ON CONFLICT ... DO UPDATE SET trip_count = EXCLUDED.trip_count` (overwrite, not increment)

## Quick Start

### Prerequisites

- **Docker** & **Docker Daemon** running
- **kind** (Kubernetes in Docker): `curl -Lo ./kind https://kind.sigs.k8s.io/dl/v0.20.0/kind-darwin-amd64 && chmod +x ./kind && mv ./kind /usr/local/bin/`
- **kubectl**: `curl -LO "https://dl.k8s.io/release/$(curl -L -s https://dl.k8s.io/release/stable.txt)/bin/darwin/amd64/kubectl"`
- **Python 3.11** (for local development/testing)

### Deploy to kind Cluster (5 minutes)

1. **Create `.env` file** (password configuration):
   ```bash
   echo 'POSTGRES_PASSWORD=change-me' > .env
   ```

2. **Deploy**:
   ```bash
   # One-command deploy (includes all steps):
   make deploy

   # Or step-by-step:
   ./scripts/setup_kind.sh      # Create kind cluster
   ./scripts/deploy_infra.sh    # Start Docker Compose (Kafka, Postgres) on host + create K8s secret from .env
   ./scripts/deploy_apps.sh     # Build images & deploy producer/processor to kind
   ./scripts/smoke_test.sh      # Verify deployment
   ```

### Run the Data Pipeline

Once deployed, the pipeline runs automatically. Open three terminals:

**Terminal 1: Watch Producer** (reads CSV, publishes to Kafka)
```bash
kubectl logs -n taxi-streaming -f deployment/producer
```

**Terminal 2: Watch Processor** (consumes, validates, routes to DLQ/retry, aggregates, writes to Postgres)
```bash
kubectl logs -n taxi-streaming -f deployment/processor
```

**Terminal 3: Query Results**
```bash
# Port-forward to Postgres (runs on host via Docker Compose)
kubectl port-forward -n taxi-streaming svc/postgres-postgresql 5432:5432 &

# Connect to database (use password from .env)
psql -h localhost -U postgres -d taxi_db -c \
  "SELECT window_start, pickup_zone_id, trip_count FROM demand_1min ORDER BY window_start DESC LIMIT 10;"
```

### Query Processed Results

```bash
# Option 1: Port-forward and query via psql
kubectl port-forward -n taxi-streaming svc/postgres-postgresql 5432:5432 &
psql -h localhost -U postgres -d taxi_db

# Option 2: Query directly from command line
kubectl port-forward -n taxi-streaming svc/postgres-postgresql 5432:5432 > /dev/null 2>&1 &
sleep 2
psql -h localhost -U postgres -d taxi_db -c "SELECT window_start, pickup_zone_id, trip_count FROM demand_1min ORDER BY window_start DESC LIMIT 10;"
```

**Example SQL Queries:**

```sql
-- View latest aggregated metrics
SELECT window_start, pickup_zone_id, trip_count, updated_at
FROM demand_1min
ORDER BY window_start DESC, pickup_zone_id
LIMIT 20;

-- Demand per zone (last hour)
SELECT window_start, pickup_zone_id, trip_count
FROM demand_1min
WHERE window_start >= NOW() - INTERVAL '1 hour'
ORDER BY window_start DESC;

-- Top 5 zones by total trips
SELECT pickup_zone_id, SUM(trip_count) as total_trips
FROM demand_1min
GROUP BY pickup_zone_id
ORDER BY total_trips DESC
LIMIT 5;

-- Pipeline summary
SELECT COUNT(DISTINCT window_start) as windows_processed, 
       SUM(trip_count) as total_trips
FROM demand_1min;

-- Last update
SELECT MAX(updated_at) as last_update FROM demand_1min;
```

## Local Development (without Kubernetes)

### Run Producer

```bash
cd producer
pipenv install
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
TOPIC_TRIPS_RAW=trips_raw \
EVENTS_PER_SEC=5 \
pipenv run python app.py
```

### Run Processor

```bash
cd processor
pipenv install

# Load password from .env (or set manually)
export $(cat ../.env | xargs)

KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
TOPIC_TRIPS_RAW=trips_raw \
CONSUMER_GROUP=taxi-processor \
POSTGRES_HOST=localhost \
POSTGRES_DB=taxi_db \
POSTGRES_USER=postgres \
POSTGRES_PASSWORD=$POSTGRES_PASSWORD \
pipenv run python app.py
```

### Run Tests

```bash
# Producer tests
cd producer && pipenv install && pipenv run python -m unittest discover tests

# Processor tests
cd processor && pipenv install && pipenv run python -m unittest discover tests
```

## Configuration

### PostgreSQL Password (via .env)

**⚠️ Important:** The Postgres password is managed via a `.env` file at the repository root.

1. **Create or edit `.env`** at the repo root:
   ```bash
   # .env (repository root)
   POSTGRES_PASSWORD=your-secure-password-here
   ```

2. **Where the password is used:**
   - **Docker Compose** (`infra/docker-compose.kafka-postgres.yml`): Sets Postgres container password
   - **Kubernetes Secret** (`taxi-secrets`): Created by `scripts/deploy_infra.sh` from `.env`
   - **Local development**: Pass as environment variable when running producer/processor locally

3. **Running deployment scripts:**
   ```bash
   # deploy_infra.sh reads POSTGRES_PASSWORD from .env automatically
   ./scripts/deploy_infra.sh
   ```

4. **For local development:**
   ```bash
   # Explicitly set when running apps locally
   cd producer
   POSTGRES_PASSWORD=your-password pipenv run python app.py
   ```

**Security note:** Never commit `.env` to version control. Add it to `.gitignore` (already included in this repo).

### Environment Variables

**Producer** (`producer/app.py`):
- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `TOPIC_TRIPS_RAW` (default: `trips_raw`)
- `EVENTS_PER_SEC` (default: `1`)
- `CSV_PATH` (default: `sample_data/nyc_taxi_sample.csv`)

**Processor** (`processor/app.py`):
- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `TOPIC_TRIPS_RAW` (default: `trips_raw`)
- `CONSUMER_GROUP` (default: `taxi-processor`)
- `POSTGRES_HOST` (default: `localhost`)
- `POSTGRES_PORT` (default: `5432`)
- `POSTGRES_DB` (default: `taxi_db`)
- `POSTGRES_USER` (default: `postgres`)
- `POSTGRES_PASSWORD` (default: `password`) – **set via `.env` file**

### Kubernetes ConfigMap & Secrets

- **ConfigMap**: `infra/k8s/configmap.yaml` – non-sensitive env vars (Kafka bootstrap servers, database host/port, topics)
- **Secret**: `taxi-secrets` – Postgres password created from `.env` by `scripts/deploy_infra.sh`
  - Automatically created during `./scripts/deploy_infra.sh`
  - Mounted into producer and processor pods

## Data Flow

1. **CSV Source** (or synthetic generation)
   - Sample CSV: `trip_id,pickup_datetime,pickup_zone_id,passenger_count,trip_distance,payment_type,fare_amount`

2. **Event Schema** (JSON published to Kafka)
   ```json
   {
     "trip_id": "trip_001",
     "pickup_datetime": "2024-02-21 08:23:45",
     "pickup_zone_id": 42,
     "passenger_count": 2,
     "trip_distance": 5.5,
     "payment_type": "credit",
     "fare_amount": 25.50,
     "timestamp_utc": "2024-02-21T12:34:56.789012"
   }
   ```

3. **Processing**
   - Validation: schema, type checks, range validation (zone > 0, passenger_count > 0, etc.)
   - Windowing: round `pickup_datetime` to minute boundary
   - Aggregation: group by (window_start, pickup_zone_id) → sum trip_count

4. **Storage** (Postgres)
   - Table: `demand_1min(window_start TIMESTAMP, pickup_zone_id INT, trip_count INT, updated_at TIMESTAMP)`
   - Upsert logic: on conflict, increment trip_count and update timestamp
   - Supports replaying events (idempotent via unique constraint)

## Reliability & Failure Handling

### At-Least-Once with Idempotent Writes

This pipeline implements **at-least-once semantics** with **idempotent database writes**, ensuring safe fault recovery without data loss or duplication.

- **Offset Commit**: Only committed after successful DB write or publish to DLQ/retry topic
- **Idempotent Upserts**: Window aggregates are flushed as absolute values (overwrite, not increment)
- **Message Replay Safety**: Reprocessed messages overwrite with the same values → no double-counting

See [docs/architecture.md#reliability--consistency](docs/architecture.md#reliability--consistency) for detailed explanation.

### Dead-Letter Queue (DLQ) & Automatic Retry

- **Validation Failures** → Published to `trips_dlq` (operators investigate)
- **Transient Errors** (DB, network) → Published to `trips_retry_10s` (auto-retried up to 5 times)
- **Max Retries Exceeded** → Routed to DLQ
- **Offset Safety**: Only committed after successful publish to DLQ/retry

### Consumer Groups & Horizontal Scaling

Multiple processor instances can share the load by using the same `CONSUMER_GROUP`. Kafka distributes partitions among active consumers.

```bash
# Scale to 3 processor instances
kubectl scale deployment processor --replicas=3 -n taxi-streaming
```

## Monitoring & Observability

### Processor Metrics (Logged to stdout)

The processor logs the following counters every 30 seconds (or when idle):

```
Processed 1000 valid, 5 invalid events
Valid: 1000, Invalid: 5, Processed: 995, DLQ: 5, Retried: 3
```

**Metrics**:
- **valid_events**: Events passing validation
- **invalid_events**: Events routed to DLQ
- **processed_events**: Events aggregated into windows
- **dlq_events**: Total messages sent to DLQ
- **retry_events**: Total messages sent to retry topic

### View Processor Logs

```bash
# Real-time logs
kubectl logs -n taxi-streaming -f deployment/processor

# Last 50 lines
kubectl logs -n taxi-streaming deployment/processor --tail=50

# Last 5 minutes
kubectl logs -n taxi-streaming deployment/processor --since=5m
```

### Monitor Kafka Topics

```bash
# List all topics
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list

# Check topic sizes and lag
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group taxi-processor --describe

# Read from DLQ (validation failures)
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic trips_dlq --from-beginning --max-messages=10

# Read from retry topic
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic trips_retry_10s --from-beginning --max-messages=10
```

### Query Postgres for Aggregated Metrics

```bash
# Connect to Postgres
kubectl port-forward -n taxi-streaming svc/postgres-postgresql 5432:5432 &
psql -h localhost -U postgres -d taxi_db

# Query demand metrics
SELECT window_start, pickup_zone_id, trip_count, updated_at
FROM demand_1min
ORDER BY window_start DESC, pickup_zone_id
LIMIT 20;

# Check table size
SELECT COUNT(*) as total_records, 
       MIN(window_start) as earliest_window,
       MAX(window_start) as latest_window
FROM demand_1min;
```

### Recommended Monitoring Stack (Future)

For production, consider adding:
- **Prometheus**: Scrape processor metrics (event counters, DLQ/retry rates)
- **Grafana**: Visualize pipelines health (throughput, lag, DLQ count)
- **Alerting**: Send alerts when DLQ count exceeds threshold or lag grows

## Industrial Relevance: IoT & Telemetry

While this pipeline demonstrates taxi demand metrics, the architecture applies directly to **Industrial IoT / Telemetry** systems (e.g., **Precision Drilling rig monitoring**, sensor networks):

- **Event Source** → Rig sensors (pressure, temperature, torque, RPM)
- **Validation** → Check sensor readings against expected ranges
- **Aggregation** → Roll up raw sensor data into minute/hour windows (average, max, min, stddev)
- **Storage** → Time-series database (Postgres with `timescaledb` extension, InfluxDB, Prometheus)
- **Alerting** → Trigger alerts on anomalies (e.g., pressure spike, temperature excursion)

See [docs/iot_mapping.md](docs/iot_mapping.md) for a detailed mapping to Precision Drilling use cases.

## Cleanup

```bash
./scripts/teardown.sh
# Optionally delete the kind cluster
kind delete cluster --name taxi-streaming
```

## Project Structure

```
kafka-k8s-nyc-taxi-streaming/
├── producer/
│   ├── app.py                 # Producer application
│   ├── Dockerfile             # Container image
│   ├── Pipfile                # Python dependencies
│   ├── README.md              # Producer-specific notes
│   └── tests/
│       ├── test_producer.py   # Unit tests
│       └── __init__.py
├── processor/
│   ├── app.py                 # Processor application
│   ├── Dockerfile             # Container image
│   ├── Pipfile                # Python dependencies
│   ├── README.md              # Processor-specific notes
│   └── tests/
│       ├── test_processor.py  # Unit tests
│       └── __init__.py
├── infra/
│   └── k8s/
│       ├── namespace.yaml              # K8s namespace
│       ├── configmap.yaml              # Non-secret env vars
│       ├── secret.yaml                 # Postgres password (placeholder)
│       ├── producer-deployment.yaml    # Producer Deployment
│       ├── producer-service.yaml       # Producer Service
│       ├── processor-deployment.yaml   # Processor Deployment
│       └── processor-service.yaml      # Processor Service
├── scripts/
│   ├── setup_kind.sh          # Create kind cluster
│   ├── deploy_infra.sh        # Deploy Kafka & Postgres via Helm
│   ├── deploy_apps.sh         # Build & deploy apps
│   ├── smoke_test.sh          # Verify deployment
│   └── teardown.sh            # Clean up
├── sample_data/
│   ├── nyc_taxi_sample.csv    # Sample dataset (see README.md in folder)
│   └── README.md              # Data format notes
├── docs/
│   ├── architecture.md        # Detailed architecture
│   └── iot_mapping.md         # Industrial IoT relevance
├── .gitignore                 # Git ignore rules
├── Makefile                   # Optional convenience targets
├── LICENSE                    # MIT License
└── README.md                  # This file
```

## Testing

### Unit Tests

```bash
# Test producer
cd producer && pipenv run python -m unittest discover tests

# Test processor
cd processor && pipenv run python -m unittest discover tests
```

### Integration Tests (Manual)

1. Deploy the pipeline (see Quick Start)
2. Monitor logs for events flowing through
3. Query Postgres to verify aggregations
4. Scale processor replicas and confirm load distribution

## Contributing

- Follow PEP 8 style guide
- Add unit tests for new features
- Keep Docker images minimal (slim base images)
- Update documentation when modifying architecture

## License

MIT – see [LICENSE](LICENSE)

## Support & Issues

For questions or issues:
1. Check [docs/architecture.md](docs/architecture.md) for detailed design
2. Review logs: `kubectl logs -n taxi-streaming deployment/{producer,processor}`
3. Test locally before deploying to K8s

---

**Built with**: Python 3.11, Kafka (Confluent), PostgreSQL, Kubernetes (kind), Helm
