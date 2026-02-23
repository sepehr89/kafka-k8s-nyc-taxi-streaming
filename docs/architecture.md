# Architecture

## System Overview

The NYC Taxi Streaming Pipeline is a real-time event processing system designed to capture, validate, aggregate, and reliably persist taxi trip events with idempotent writes and failure handling.

### Deployment Model: Docker Compose + Kubernetes (kind)

```
┌──────────────────────────────────────────────────────────────────────┐
│                        HOST MACHINE                                   │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │        Docker Compose: Infrastructure                          │  │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │  │
│  │  │   Zookeeper  │  │    Kafka     │  │ PostgreSQL   │          │  │
│  │  │              │  │              │  │              │          │  │
│  │  │ :2181        │  │ :9092        │  │ :55432       │          │  │
│  │  └──────────────┘  └──────────────┘  └──────────────┘          │  │
│  │       Topics:                                                   │  │
│  │       - trips_raw      (raw events)                            │  │
│  │       - trips_retry_10s (transient failures)                   │  │
│  │       - trips_dlq      (validation failures)                   │  │
│  └────────────────────────────────────────────────────────────────┘  │
│                               ▲                                        │
│                               │ (host.docker.internal)                │
│                               │                                       │
│  ┌────────────────────────────┼────────────────────────────────────┐  │
│  │        kind Cluster (Kubernetes)                               │  │
│  │                            │                                    │  │
│  │  ┌──────────────────┐     │   ┌──────────────────┐             │  │
│  │  │     Producer     │     │   │    Processor     │             │  │
│  │  │  (in Pod)        │─────┼──>│  (in Pod)        │             │  │
│  │  │                  │     │   │                  │             │  │
│  │  └──────────────────┘     │   └──────────────────┘             │  │
│  │                           │          │                         │  │
│  │      Reads CSV            │          │ (writes aggregates)    │  │
│  │                           │          │                         │  │
│  │  trip_raw topic ◄─────────┘          │                         │  │
│  │  retry topic  ◄──────────────────────┘                         │  │
│  │  dlq topic    ◄──────────────────────┘                         │  │
│  │                                                                 │  │
│  └─────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
```

### High-Level Data Flow

```
CSV Input (or synthetic)
    │
    ▼
┌─────────────────┐
│    Producer     │    - Validates event format
│  (in kind pod)  │    - Rate-limits (2 events/sec default)
└────────┬────────┘    - Publishes to trips_raw topic
         │
         ▼ (Kafka)
     trips_raw (topic)
         │
         ▼
┌─────────────────┐
│   Processor     │    1. Consume from trips_raw & trips_retry_10s
│  (in kind pod)  │    2. Validate event
└────┬────────────┘    3. If invalid → publish to trips_dlq + commit
     │                 4. If transient error → publish to trips_retry_10s + commit
     │                 5. If valid → aggregate into window
     │                 6. Periodically flush to DB (idempotent overwrites)
     │
     ├─────► trips_dlq (validation failures)
     ├─────► trips_retry_10s (transient errors, auto-retry up to 5x)
     │
     ▼
  PostgreSQL (demand_1min table)
     │
     └─────► SELECT queries for real-time demand metrics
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

**Purpose**: Consume, validate, route failures to DLQ/retry, aggregate, and persist events with idempotent writes.

**Processing Pipeline**:
1. **Consume**: Fetch batches from `trips_raw` and `trips_retry_10s` topics
2. **Validate**: Check schema, types, ranges
   - **If invalid** → publish to `trips_dlq` (dead-letter queue) + commit offset
   - **If transient error** (DB, network) → publish to `trips_retry_10s` with attempt metadata + commit offset
3. **Aggregate**: Group events by (window_start, pickup_zone_id) into in-memory accumulator
   - Window size: 1 minute
   - Window function: round `pickup_datetime` down to minute boundary
   - Maintains cumulative `trip_count` for each window key
4. **Flush periodically** (every 10s by default): Write aggregates to Postgres with idempotent overwrites
   - Uses `ON CONFLICT ... DO UPDATE SET trip_count = EXCLUDED.trip_count` (overwrite, not increment)
   - Ensures replayed messages don't double-count
5. **Retry logic**: Processor also consumes from `trips_retry_10s`
   - Attempts up to `MAX_RETRIES` (default: 5) times
   - If max retries exceeded → route to DLQ
   - Increment `attempt` counter with each retry

**Key Classes**:
- `EventValidator`: Validates event schema and types
- `WindowAggregator`: Rounds datetime and aggregates by window
- `KafkaProducerService`: Publishes to DLQ and retry topics
- `PostgresMetricsWriter`: Connects to DB, performs idempotent upserts
- `KafkaConsumerService`: Consumes from multiple topics, manages offsets
- `EventProcessor`: Orchestrates the entire pipeline

**Consumer Group**: `taxi-processor`
- Multiple instances can scale horizontally by sharing a single consumer group
- Kafka distributes partitions among instances

**Observability**:
- Logs counters: `valid_events`, `invalid_events`, `processed_events`, `dlq_events`, `retry_events`
- Periodic summary logged every 30s of idle time

### 4. Kafka Topics

**trips_raw** (primary input):
- Raw trip events from producer
- Events: `{trip_id, pickup_datetime, pickup_zone_id, passenger_count, trip_distance, payment_type, fare_amount}`

**trips_retry_10s** (automatic retry):
- Events that failed transiently (DB error, network timeout, etc.)
- Payload: `{original_event, error_reason, attempt, first_seen, last_failed}`
- Processor retries up to MAX_RETRIES times
- If max retries exceeded → routed to `trips_dlq`

**trips_dlq** (dead-letter queue):
- Validation failures (malformed events) and max-retry exhaustion
- Payload: `{original_event, error_reason, timestamp}`
- Operators monitor DLQ for schema issues and systematic failures

### 5. PostgreSQL (demand_1min Table)

**Purpose**: Store aggregated minute-level demand metrics with idempotent writes.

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

**Idempotent Upsert Logic** (overwrite strategy):
```sql
INSERT INTO demand_1min (window_start, pickup_zone_id, trip_count, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT (window_start, pickup_zone_id) DO UPDATE
SET trip_count = EXCLUDED.trip_count,
    updated_at = CURRENT_TIMESTAMP;
```

**Why overwrite instead of increment**:
- Processor maintains in-memory windows and flushes with absolute `trip_count` per window
- Replayed messages (e.g., after processor restart) overwrite with the same value → idempotent
- Prevents double-counting if windows are reprocessed or flushed multiple times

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
   │  Kafka Topics   │
   │  trips_raw      │
   │  trips_retry    │
   │  trips_dlq      │
   └─────────────────┘
         │
         │
    ┌────┴──────────────┐
    │   Processor       │
    │ (Parallel        │
    │  instances)      │
    ├────────────┬─────┤
    │            │     │
    ▼            ▼     ▼
   Validate   Aggregate Route
    │          (window)  │
    │            │       │
    ├────────────┤       │
    │            │       │
    │  Invalid───┼─────>trips_dlq
    │            │
    │  Transient │
    │  error────>trips_retry_10s
    │            │
    │   Valid   │
    │     Flush DB (idempotent overwrite)
    │            │
    ▼            ▼
  demand_1min table
       │
       └──────> SELECT queries for real-time metrics
```│   Processor 1   │  (or multiple instances)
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

### At-Least-Once Processing with Idempotent Sink Writes

This pipeline implements **at-least-once semantics** with **idempotent database writes**, enabling safe fault recovery without data loss or duplication.

**Why at-least-once (not exactly-once)**:
- Exactly-once requires coordination between Kafka offset commits and DB writes (distributed transactions), which is complex and slow
- At-least-once is simpler, faster, and sufficient if the sink is idempotent
- This pipeline is idempotent: replayed messages overwrite with the same values, never double-count

**How it works**:

1. **Kafka Consumer Offset Management**:
   - Offsets are NOT auto-committed
   - Offsets are committed only after:
     - Successful database write (for valid events), OR
     - Successful publish to DLQ/retry topic (for failed events)
   - If processor crashes mid-processing, offsets remain at previous checkpoint
   - Upon restart, messages are reprocessed (at-least-once guarantee)

2. **Idempotent Window Aggregation**:
   - Processor maintains in-memory accumulator: `{(window_start, pickup_zone_id) → trip_count}`
   - Every 10 seconds (configurable), flusher flushes all accumulated windows to DB
   - Each window is written with an absolute `trip_count`, not an increment
   - The database upsert uses `ON CONFLICT ... DO UPDATE SET trip_count = EXCLUDED.trip_count`
   - Result: Replayed messages overwrite with the same value → idempotent

3. **Example Scenario** (idempotency in action):
   ```
   Minute 08:23:
     Event 1: trip_id=T001, zone=42 → trips accumulated: {(08:23, 42): 1}
     Event 2: trip_id=T002, zone=42 → trips accumulated: {(08:23, 42): 2}
     Event 3: trip_id=T003, zone=42 → trips accumulated: {(08:23, 42): 3}
   
   At t=10s: Flush to DB
     INSERT INTO demand_1min (08:23, 42, 3, ...) 
     ON CONFLICT (...) DO UPDATE SET trip_count = 3
     ← DB now has (08:23, 42, 3)
   
   [Processor crashes and restarts]
   
   Reprocess: same three events again
     Event 1, 2, 3 → trips accumulated: {(08:23, 42): 3}
     Flush: INSERT (...) ON CONFLICT (...) DO UPDATE SET trip_count = 3
     ← DB still has (08:23, 42, 3) (no double-counting!)
   ```

4. **DLQ & Retry Handling**:
   - Validation failures: Published to `trips_dlq` (operators investigate schema issues)
   - Transient errors: Published to `trips_retry_10s` with attempt counter (auto-retry up to 5x)
   - After max retries → routed to DLQ
   - Offset only committed after successful publish to DLQ/retry → no message loss

5. **Validation**:
   - Invalid events are logged, routed to DLQ, and offset committed
   - Processing continues uninterrupted (fail-open design)
   - Operators can monitor DLQ for systematic schema issues

### Scalability

**Horizontal Scaling**:
- Multiple processor instances consume from the same consumer group
- Kafka partitions are distributed among instances
- Each partition's events are processed by exactly one instance (single partition, single consumer in this demo)
- Window aggregation is per-instance; flushing is independent and idempotent

**Example** (scale to 3 replicas):
```bash
kubectl scale deployment processor --replicas=3 -n taxi-streaming
```

### Monitoring & Observability

**Processor Metrics** (logged to stdout):
- `valid_events`: Events passing validation
- `invalid_events`: Events routed to DLQ
- `processed_events`: Events aggregated into windows
- `dlq_events`: Total events sent to DLQ
- `retry_events`: Total events sent to retry topic

**Logging**:
- All components log to stdout (captured by K8s logs)
- View logs: `kubectl logs -n taxi-streaming -f deployment/{producer,processor}`
- DLQ and retry topic contents: Query Kafka topics directly or via consumer

**Additional Metrics** (recommended future work):
- Producer: events published/sec, CSV rows processed
- Processor: events consumed/sec, window flush frequency, DB write latency
- Kafka: consumer lag, topic sizes
- Postgres: table size, query latency, connection pool usage
- DLQ: event count, error distribution by reason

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

## Infrastructure: Docker Compose + Kubernetes

### Docker Compose (Kafka, PostgreSQL on Host)

Deployed via `infra/docker-compose.kafka-postgres.yml`:

**Services**:
- **Zookeeper**: Coordination for Kafka brokers (port 2181)
- **Kafka**: Confluent broker (port 9092, advertises as `host.docker.internal:9092` for kind pods)
- **PostgreSQL**: Bitnami image, initializes `taxi_db` (port 55432)

**Configuration**:
- Kafka advertised listeners: `PLAINTEXT://host.docker.internal:9092,PLAINTEXT_INTERNAL://kafka:29092`
  - Allows kind pods to connect via `host.docker.internal`
  - Internal broker communication via service name `kafka`
- Postgres password: Read from `.env` file at deployment time
- No persistent storage (ephemeral; suitable for local dev)

**Why Docker Compose instead of Helm**:
- Faster startup (no Helm chart overhead)
- Easier to inspect: `docker compose ps`, `docker logs kafka`
- Reproducible for local development
- No additional CLIs or chart version management

### Kubernetes (Deployment on kind)

Deployed via K8s manifests in `infra/k8s/`:

**Namespace**: `taxi-streaming` (isolated from other workloads)

**ConfigMap** (`taxi-config`):
- Non-sensitive config: Kafka bootstrap servers, Postgres host/port, topic names, environment settings

**Secret** (`taxi-secrets`):
- Postgres password (populated by `scripts/deploy_infra.sh` from `.env` file)

**Deployments**:
- **Producer**: Reads CSV, publishes to Kafka, 1 replica
- **Processor**: Consumes from Kafka, aggregates, writes to Postgres, scalable (default 1, can increase)

## Deployment Scripts

### setup_kind.sh
- Creates a local Kubernetes cluster using `kind`
- Configures kubectl context to `taxi-streaming`

### deploy_infra.sh
- Creates `taxi-streaming` namespace
- Starts Docker Compose stack (Kafka, Postgres) on host
- Reads `.env` file and creates K8s secret `taxi-secrets` with Postgres password
- Configures ConfigMap with connection details for kind pods

### deploy_apps.sh
- Builds Docker images for producer and processor
- Loads images into kind cluster (so pods can run them)
- Applies K8s manifests (namespace, config, secret, deployments, services)
- Waits for producer and processor pods to be ready

### smoke_test.sh
- Verifies pods are running and ready
- Port-forwards to Kafka and Postgres (optional, for manual testing)
- Runs basic connectivity tests
- Displays logs from producer and processor

### teardown.sh
- Removes application deployments and services
- Stops Docker Compose stack
- Optionally deletes kind cluster

## Performance Considerations

### Producer
- **CSV Reading**: Depends on file size; for large CSVs, pre-process to multiple files
- **Rate Limiting**: Default 2 events/sec; adjust `EVENTS_PER_SEC` for higher throughput
- **Kafka Publishing**: Async with callback; batch sends for higher throughput

### Processor
- **Validation**: O(1) per event; negligible overhead
- **Aggregation**: O(1) per event (hash map); memory usage scales with unique windows
- **Window Flushing**: Every 10s by default; configurable via `WINDOW_FLUSH_INTERVAL_SEC`
- **Database Writes**: Idempotent overwrites; ~1 round-trip per flush cycle
- **Consumer Lag**: Monitor via `kafka-consumer-groups` command or processor logs

### Database
- **Upsert Performance**: O(log N) lookup + insert/update; indexed by PK
- **Retention**: `demand_1min` table grows indefinitely; consider archiving old windows (> 30 days)
- **Connection Pooling**: In production, add connection pooling (pgbouncer, PgBouncer)
- **Partitioning**: For large tables, consider partitioning by `window_start` (e.g., monthly partitions)

### Kafka
- **Topics**: Single partition (for demo); in production, increase for throughput and fault tolerance
- **Retention**: Default 7 days; tune based on replay needs
- **Consumer Group**: All processor instances share one group; scales horizontally with partitions

## Future Enhancements

1. **Multiple Partitions**: Distribute producer load across Kafka partitions
2. **Exactly-Once Idempotency Key**: Use `trip_id + window_start` for deduplication
3. **Metrics Export**: Prometheus metrics endpoint on producer/processor
4. **Schema Registry**: Manage event schema evolution with Confluent Schema Registry
5. **Time-Series Optimization**: Migrate to TimescaleDB for better compression
6. **Alerting**: Integrate with Prometheus/Grafana for anomaly detection
7. **API**: REST endpoint to query demand metrics
8. **Multi-Zone Aggregation**: Roll up metrics to broader geographic regions
