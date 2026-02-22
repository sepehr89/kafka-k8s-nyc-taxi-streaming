# Architecture

## System Overview

The NYC Taxi Streaming Pipeline is a real-time event processing system designed to capture, validate, and aggregate taxi trip events in a scalable, reliable manner.

### High-Level Diagram

```
┌────────────────────────────────────────────────────────────────────┐
│                        Kubernetes Cluster                          │
├────────────────────────────────────────────────────────────────────┤
│                                                                    │
│  ┌──────────────┐              ┌──────────────┐                   │
│  │   Producer   │──Kafka┬──────│  Processor   │                   │
│  │ (CSV + Rate) │       │      │ (Validate &  │                   │
│  │   Limiter    │       │      │  Aggregate)  │                   │
│  └──────────────┘       │      └──────────────┘                   │
│                         │              │                          │
│                    ┌────▼────┐         │                          │
│                    │  Kafka  │         │                          │
│                    │ Topic:  │         │                          │
│                    │trips_raw│         │                          │
│                    └─────────┘         │                          │
│                                        │                          │
│                                ┌───────▼────────┐                │
│                                │  PostgreSQL    │                │
│                                │ demand_1min    │                │
│                                └────────────────┘                │
│                                                                   │
└────────────────────────────────────────────────────────────────────┘
```

## Components

### 1. Producer (producer/app.py)

**Purpose**: Simulate real-time taxi trip events.

**Features**:
- Reads from CSV file (`sample_data/nyc_taxi_sample.csv`)
- Falls back to synthetic event generation if CSV unavailable
- Rate-limited publication (default: 2 events/sec)
- Configurable via environment variables

**Key Classes**:
- `CSVEventReader`: Reads CSV rows
- `EventSchema`: Converts rows to standardized JSON
- `SyntheticEventGenerator`: Generates synthetic events
- `KafkaProducerService`: Publishes to Kafka
- `EventRateLimiter`: Controls publication rate

**Event Schema**:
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

### 2. Kafka Topic (trips_raw)

**Purpose**: Decouple producer from processor; enable replaying events.

**Configuration**:
- Topic: `trips_raw`
- Partitions: 1 (default; increase for scale)
- Replication: 1 (default; increase for reliability)
- Retention: 7 days (Helm default)

**Message Format**: JSON (event schema above)

### 3. Processor (processor/app.py)

**Purpose**: Consume, validate, aggregate, and persist events.

**Pipeline**:
1. **Consume**: Fetch batches from `trips_raw` topic
2. **Validate**: Check schema, types, ranges
3. **Aggregate**: Group by (window_start, pickup_zone_id)
   - Window size: 1 minute
   - Window function: round `pickup_datetime` down to minute
   - Aggregation: sum `trip_count`
4. **Upsert**: Write to Postgres with idempotent conflict resolution
5. **Commit**: Commit Kafka offsets only after successful DB write

**Key Classes**:
- `EventValidator`: Validates event schema
- `WindowAggregator`: Rounds datetime and aggregates by window
- `PostgresMetricsWriter`: Connects to DB, manages writes
- `KafkaConsumerService`: Consumes messages, manages offsets
- `EventProcessor`: Orchestrates the pipeline

**Consumer Group**: `taxi-processor`
- Multiple instances of the processor can scale horizontally by sharing a single consumer group
- Kafka distributes partitions among instances

### 4. PostgreSQL (demand_1min Table)

**Purpose**: Store aggregated minute-level demand metrics.

**Schema**:
```sql
CREATE TABLE demand_1min (
  window_start TIMESTAMP NOT NULL,
  pickup_zone_id INTEGER NOT NULL,
  trip_count INTEGER NOT NULL,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (window_start, pickup_zone_id)
);
```

**Upsert Logic**:
```sql
INSERT INTO demand_1min (window_start, pickup_zone_id, trip_count, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT (window_start, pickup_zone_id) DO UPDATE
SET trip_count = demand_1min.trip_count + EXCLUDED.trip_count,
    updated_at = CURRENT_TIMESTAMP;
```

**Index**:
- `idx_demand_1min_window`: On `window_start DESC` for fast time-series queries

## Data Flow

```
CSV File / Synthetic Events
         │
         ▼
   ┌─────────────┐
   │   Producer  │
   │   - Parse   │
   │   - Validate│
   │   - Rate    │
   └─────────────┘
         │
         │ (JSON events)
         ▼
   ┌─────────────────┐
   │  Kafka Topic    │
   │  trips_raw      │
   │  (Partitioned)  │
   └─────────────────┘
         │
         │
    ┌────┴────┬────────┐
    │ (Parallel: consumer group)
    ▼         ▼
┌─────────────────┐
│   Processor 1   │  (or multiple instances)
│   - Validate    │
│   - Aggregate   │
│   - Batch       │
└─────────────────┘
    │
    │ (Upsert batch)
    ▼
┌─────────────────┐
│   PostgreSQL    │
│   demand_1min   │
│   (Aggregates)  │
└─────────────────┘
```

## Reliability & Consistency

### Exactly-Once Semantics

1. **Consumer Offset Management**:
   - Offsets are NOT auto-committed
   - Offsets are committed only after successful database write
   - If processor crashes during processing, offsets remain at previous checkpoint → messages are reprocessed

2. **Idempotent Writes**:
   - PostgreSQL `ON CONFLICT` ensures duplicate events don't double-count
   - The same event can be safely reprocessed multiple times with the same result

3. **Validation**:
   - Invalid events are logged but not written to DB
   - Processing continues uninterrupted (fail-open design)

### Scalability

**Horizontal Scaling**:
- Multiple processor instances consume from the same consumer group
- Kafka partitions are distributed among instances
- Each partition's events are processed by exactly one instance (single partition, single consumer in this demo)

**Example** (scale to 3 replicas):
```bash
kubectl scale deployment processor --replicas=3 -n taxi-streaming
```

### Monitoring & Observability

**Logging**:
- All components log to stdout (captured by K8s)
- View logs: `kubectl logs -n taxi-streaming -f deployment/{producer,processor}`

**Metrics** (not included in init PR, but recommended):
- Producer: events published/sec, CSV rows processed
- Processor: events consumed/sec, validation failures, aggregation latency
- Kafka: lag (offset difference), throughput
- Postgres: write latency, connection pool usage

## Kubernetes Deployment

### Namespace

- Isolated namespace: `taxi-streaming`
- Separates demo from other workloads

### ConfigMap & Secrets

**ConfigMap** (`configmap.yaml`):
- Non-sensitive environment variables
- Shared across producer and processor

**Secret** (`secret.yaml`):
- Postgres password
- PLACEHOLDER: must be changed before production deployment

### Deployments

**Producer**:
- Replicas: 1 (can scale, but CSV reading may bottleneck)
- Resources: 100m CPU request, 256Mi memory request
- Volume: ConfigMap for `sample_data/nyc_taxi_sample.csv`

**Processor**:
- Replicas: 1 (scalable via consumer groups)
- Resources: 100m CPU request, 256Mi memory request
- Environment: pulls from ConfigMap and Secret

### Services

**Optional** (not strictly needed for this demo):
- `producer-service`: ClusterIP service (internal)
- `processor-service`: ClusterIP service (internal)

In a real deployment, these might expose metrics or health endpoints.

## Infrastructure (Helm)

### Kafka (Bitnami Chart)

```bash
helm install kafka bitnami/kafka \
  --namespace taxi-streaming \
  --set "persistence.enabled=false" \
  --set "controller.replicaCount=1" \
  --set "broker.replicaCount=1"
```

- Single-broker deployment (suitable for development/demo)
- No persistent storage (ephemeral)
- For production: increase replicas and enable persistence

### PostgreSQL (Bitnami Chart)

```bash
helm install postgres bitnami/postgresql \
  --namespace taxi-streaming \
  --set "auth.postgresPassword=..."
  --set "primary.persistence.enabled=false"
```

- Single primary (no replication in demo)
- Initializes database `taxi_db` via SQL script
- No persistent storage (ephemeral)
- For production: enable replication, persistence, and backups

## Deployment Scripts

### setup_kind.sh
- Creates a local Kubernetes cluster using `kind`
- Configures kubectl context

### deploy_infra.sh
- Creates `taxi-streaming` namespace
- Installs Kafka and PostgreSQL via Helm
- Waits for pods to be ready

### deploy_apps.sh
- Builds Docker images for producer and processor
- Loads images into kind cluster
- Creates ConfigMap for sample data (if available)
- Applies K8s manifests (namespace, config, secret, deployments, services)

### smoke_test.sh
- Verifies pods are running
- Port-forwards to Kafka and Postgres
- Runs basic connectivity tests
- Displays logs

### teardown.sh
- Removes application deployments and services
- Uninstalls Helm releases
- Optionally deletes kind cluster

## Performance Considerations

### Producer
- **CSV Reading**: Depends on file size; for large CSVs, pre-process to multiple files
- **Rate Limiting**: Default 2 events/sec; adjust `EVENTS_PER_SEC` for higher throughput
- **Kafka Publishing**: Async with callback; batch sends for higher throughput

### Processor
- **Validation**: O(1) per event; negligible overhead
- **Aggregation**: O(1) per event (hash map); memory usage scales with unique windows
- **Database Writes**: Batched; ~1 round-trip per batch (default: 100 messages per consume call)
- **Consumer Lag**: Monitor via `kafka-consumer-groups` command

### Database
- **Upsert Performance**: O(log N) lookup + insert/update; indexed by PK
- **Retention**: `demand_1min` table grows indefinitely; consider archiving old windows
- **Connection Pooling**: In production, add connection pooling (pgbouncer)

## Future Enhancements

1. **Multiple Partitions**: Distribute producer load across Kafka partitions
2. **Exactly-Once Idempotency Key**: Use `trip_id + window_start` for deduplication
3. **Metrics Export**: Prometheus metrics endpoint on producer/processor
4. **Schema Registry**: Manage event schema evolution with Confluent Schema Registry
5. **Time-Series Optimization**: Migrate to TimescaleDB for better compression
6. **Alerting**: Integrate with Prometheus/Grafana for anomaly detection
7. **API**: REST endpoint to query demand metrics
8. **Multi-Zone Aggregation**: Roll up metrics to broader geographic regions
