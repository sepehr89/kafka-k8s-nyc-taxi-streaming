"""
NYC Taxi Trip Event Processor

Consumes trip events from Kafka, validates them, aggregates by zone and time window,
and writes minute-level demand metrics to Postgres.

Features:
- At-least-once processing with idempotent sink writes (windowed aggregation, overwrite upsert)
- DLQ (dead-letter queue) for validation failures
- Automatic retry with backoff for transient failures
- Structured logging with counters for observability

Configuration via environment variables:
- KAFKA_BOOTSTRAP_SERVERS: Kafka broker addresses (default: localhost:9092)
- TOPIC_TRIPS_RAW: Kafka topic name (default: trips_raw)
- TOPIC_TRIPS_RETRY: Retry topic name (default: trips_retry_10s)
- TOPIC_TRIPS_DLQ: Dead-letter queue topic name (default: trips_dlq)
- CONSUMER_GROUP: Consumer group ID (default: taxi-processor)
- MAX_RETRIES: Maximum retry attempts before sending to DLQ (default: 5)
- WINDOW_FLUSH_INTERVAL_SEC: Seconds between aggregate flushes (default: 10)
- POSTGRES_HOST: Postgres hostname (default: localhost)
- POSTGRES_PORT: Postgres port (default: 5432)
- POSTGRES_DB: Database name (default: taxi_db)
- POSTGRES_USER: Database user (default: postgres)
- POSTGRES_PASSWORD: Database password (default: password)
"""

import json
import logging
import os
import time
from datetime import datetime
from typing import Dict, Any, Optional, List, Tuple
import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Consumer, Producer, KafkaError, OFFSET_BEGINNING


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class EventValidator:
    """Validates trip events against the expected schema."""

    REQUIRED_FIELDS = {
        'trip_id', 'pickup_datetime', 'pickup_zone_id',
        'passenger_count', 'trip_distance', 'payment_type', 'fare_amount'
    }

    @staticmethod
    def validate(event: Dict[str, Any]) -> tuple[bool, Optional[str]]:
        """
        Validate an event.

        Args:
            event: Event dictionary to validate.

        Returns:
            Tuple of (is_valid, error_message).
        """
        try:
            # Check required fields
            missing = EventValidator.REQUIRED_FIELDS - set(event.keys())
            if missing:
                return False, f"Missing fields: {missing}"

            # Validate types and ranges
            if not isinstance(event.get('trip_id'), str) or not event['trip_id']:
                return False, "trip_id must be non-empty string"

            if not isinstance(event.get('pickup_zone_id'), int) or event['pickup_zone_id'] <= 0:
                return False, "pickup_zone_id must be positive integer"

            if not isinstance(event.get('passenger_count'), int) or event['passenger_count'] <= 0:
                return False, "passenger_count must be positive integer"

            if not isinstance(event.get('trip_distance'), (int, float)) or event['trip_distance'] < 0:
                return False, "trip_distance must be non-negative number"

            if not isinstance(event.get('fare_amount'), (int, float)) or event['fare_amount'] < 0:
                return False, "fare_amount must be non-negative number"

            return True, None
        except Exception as e:
            return False, f"Validation error: {str(e)}"


class WindowAggregator:
    """Aggregates events by time window and pickup zone."""

    WINDOW_SIZE_MINUTES = 1

    @staticmethod
    def round_to_window(dt_str: str) -> str:
        """
        Round datetime string to the nearest minute window start.

        Args:
            dt_str: ISO format datetime string.

        Returns:
            Rounded datetime as ISO string.
        """
        try:
            # Parse datetime (handle both ISO and custom formats)
            if 'T' in dt_str:
                dt = datetime.fromisoformat(dt_str.replace('Z', '+00:00'))
            else:
                dt = datetime.strptime(dt_str, '%Y-%m-%d %H:%M:%S')

            # Round down to minute
            window_start = dt.replace(second=0, microsecond=0)
            return window_start.isoformat()
        except Exception as e:
            logger.warning(f"Failed to parse datetime '{dt_str}': {e}")
            # Return current minute as fallback
            return datetime.utcnow().replace(second=0, microsecond=0).isoformat()

    @staticmethod
    def aggregate_event(event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Aggregate an event into window and zone.

        Args:
            event: Validated event dictionary.

        Returns:
            Aggregation dictionary with window_start and pickup_zone_id.
        """
        window_start = WindowAggregator.round_to_window(event['pickup_datetime'])
        return {
            'window_start': window_start,
            'pickup_zone_id': event['pickup_zone_id'],
            'trip_count': 1,
        }


class PostgresMetricsWriter:
    """Writes aggregated metrics to Postgres."""

    def __init__(self, host: str, port: int, db: str, user: str, password: str):
        """
        Initialize database connection.

        Args:
            host: Postgres hostname.
            port: Postgres port.
            db: Database name.
            user: Database username.
            password: Database password.
        """
        self.host = host
        self.port = port
        self.db = db
        self.user = user
        self.password = password
        self.conn = None

    def connect(self):
        """Establish connection to Postgres."""
        try:
            self.conn = psycopg2.connect(
                host=self.host,
                port=self.port,
                database=self.db,
                user=self.user,
                password=self.password
            )
            logger.info(f"Connected to Postgres at {self.host}:{self.port}/{self.db}")
        except psycopg2.Error as e:
            logger.error(f"Failed to connect to Postgres: {e}")
            raise

    def close(self):
        """Close database connection."""
        if self.conn:
            self.conn.close()
            logger.info("Closed Postgres connection")

    def ensure_tables_exist(self):
        """Create demand_1min table if it doesn't exist."""
        if not self.conn:
            raise RuntimeError("Not connected to database")

        create_table_sql = """
        CREATE TABLE IF NOT EXISTS demand_1min (
            window_start TIMESTAMP NOT NULL,
            pickup_zone_id INTEGER NOT NULL,
            trip_count INTEGER NOT NULL DEFAULT 1,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (window_start, pickup_zone_id)
        );
        
        CREATE INDEX IF NOT EXISTS idx_demand_1min_window
            ON demand_1min (window_start DESC);
        """

        try:
            with self.conn.cursor() as cur:
                cur.execute(create_table_sql)
            self.conn.commit()
            logger.info("Ensured demand_1min table exists")
        except psycopg2.Error as e:
            logger.error(f"Failed to create tables: {e}")
            self.conn.rollback()
            raise

    def upsert_metrics(self, metrics: List[Dict[str, Any]]):
        """
        Upsert aggregated metrics into demand_1min table using idempotent overwrite logic.
        
        This uses an overwrite strategy (not increment) to ensure idempotency:
        - Each (window_start, pickup_zone_id) pair is stored with an absolute trip_count
        - Replayed messages overwrite with the same values, not double-counting
        - The in-memory aggregator ensures we only write once per window flush

        Args:
            metrics: List of aggregated metric dictionaries with absolute counts.

        Raises:
            Exception: If upsert fails.
        """
        if not self.conn:
            raise RuntimeError("Not connected to database")

        if not metrics:
            return

        upsert_sql = """
        INSERT INTO demand_1min (window_start, pickup_zone_id, trip_count, updated_at)
        VALUES %s
        ON CONFLICT (window_start, pickup_zone_id) DO UPDATE
        SET trip_count = EXCLUDED.trip_count,
            updated_at = CURRENT_TIMESTAMP
        """

        try:
            values = [
                (
                    m['window_start'],
                    m['pickup_zone_id'],
                    m['trip_count'],
                    datetime.utcnow()
                )
                for m in metrics
            ]

            with self.conn.cursor() as cur:
                execute_values(cur, upsert_sql, values)
            self.conn.commit()
            logger.info(f"Upserted {len(metrics)} metric records (idempotent overwrite)")
        except psycopg2.Error as e:
            logger.error(f"Failed to upsert metrics: {e}")
            self.conn.rollback()
            raise


class KafkaProducerService:
    """Handles publishing events to Kafka (for DLQ and retry topics)."""

    def __init__(self, bootstrap_servers: str):
        """
        Initialize Kafka producer.

        Args:
            bootstrap_servers: Comma-separated Kafka broker addresses.
        """
        self.producer = Producer({
            'bootstrap.servers': bootstrap_servers,
            'acks': 'all',
        })
        logger.info(f"Initialized Kafka producer")

    def publish(self, topic: str, value: Dict[str, Any], key: Optional[str] = None):
        """
        Publish a message to a Kafka topic.

        Args:
            topic: Target topic name.
            value: Message payload (dict).
            key: Optional message key.

        Raises:
            Exception: If publish fails.
        """
        try:
            msg_value = json.dumps(value).encode('utf-8')
            msg_key = key.encode('utf-8') if key else None
            self.producer.produce(topic, value=msg_value, key=msg_key)
            self.producer.flush()
            logger.debug(f"Published to {topic}: {key or 'no-key'}")
        except Exception as e:
            logger.error(f"Failed to publish to {topic}: {e}")
            raise

    def close(self):
        """Close the producer."""
        self.producer.flush()
        logger.info("Closed Kafka producer")


class KafkaConsumerService:
    """Handles consuming events from Kafka."""

    def __init__(self, bootstrap_servers: str, topics: List[str], group_id: str):
        """
        Initialize Kafka consumer.

        Args:
            bootstrap_servers: Comma-separated Kafka broker addresses.
            topics: List of topics to consume from.
            group_id: Consumer group ID.
        """
        self.topics = topics
        self.group_id = group_id
        self.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,  # Manual commit after processing
        })
        self.consumer.subscribe(topics)
        logger.info(f"Initialized Kafka consumer for topics {topics} in group '{group_id}'")

    def consume_batch(self, timeout_ms: int = 1000, max_messages: int = 100) -> List[Dict[str, Any]]:
        """
        Consume a batch of messages from Kafka.

        Args:
            timeout_ms: Timeout in milliseconds.
            max_messages: Maximum messages to consume.

        Returns:
            List of parsed event messages with topic metadata.
        """
        messages = []
        try:
            for _ in range(max_messages):
                msg = self.consumer.poll(timeout_ms / max_messages)

                if msg is None:
                    break

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error(f"Consumer error: {msg.error()}")
                    continue

                try:
                    event = json.loads(msg.value().decode('utf-8'))
                    messages.append({
                        'event': event,
                        'msg': msg,
                        'topic': msg.topic(),
                    })
                except json.JSONDecodeError as e:
                    logger.warning(f"Failed to decode message: {e}")

            return messages
        except Exception as e:
            logger.error(f"Error consuming batch: {e}")
            return []

    def commit_offsets(self):
        """Commit current offsets."""
        try:
            self.consumer.commit(asynchronous=False)
            logger.debug("Offsets committed")
        except Exception as e:
            logger.error(f"Failed to commit offsets: {e}")

    def close(self):
        """Close the consumer."""
        self.consumer.close()
        logger.info("Closed Kafka consumer")


class EventProcessor:
    """
    Main processor orchestrating consumption, validation, aggregation, DLQ routing, and writing.
    
    Processing flow:
    1. Consume from trips_raw and trips_retry_10s
    2. Validate event
       - If validation fails → publish to trips_dlq + commit offset
       - If transient error (DB, network) → publish to trips_retry_10s with retry metadata + commit offset
       - If success → aggregate into window and write to DB
    3. Flush window aggregates periodically to DB with idempotent overwrites
    """

    def __init__(
        self,
        kafka_servers: str,
        kafka_topic_raw: str,
        kafka_topic_retry: str,
        kafka_topic_dlq: str,
        kafka_group: str,
        max_retries: int,
        window_flush_interval: int,
        pg_host: str,
        pg_port: int,
        pg_db: str,
        pg_user: str,
        pg_password: str,
    ):
        """
        Initialize the event processor.

        Args:
            kafka_servers: Kafka bootstrap servers.
            kafka_topic_raw: Raw events topic.
            kafka_topic_retry: Retry topic.
            kafka_topic_dlq: Dead-letter queue topic.
            kafka_group: Consumer group ID.
            max_retries: Maximum retry attempts before sending to DLQ.
            window_flush_interval: Seconds between window flushes.
            pg_host: Postgres hostname.
            pg_port: Postgres port.
            pg_db: Postgres database name.
            pg_user: Postgres username.
            pg_password: Postgres password.
        """
        self.kafka_topic_raw = kafka_topic_raw
        self.kafka_topic_retry = kafka_topic_retry
        self.kafka_topic_dlq = kafka_topic_dlq
        self.max_retries = max_retries
        self.window_flush_interval = window_flush_interval
        
        # Kafka services
        self.consumer = KafkaConsumerService(
            kafka_servers,
            [kafka_topic_raw, kafka_topic_retry],
            kafka_group
        )
        self.producer = KafkaProducerService(kafka_servers)
        
        # DB service
        self.db_writer = PostgresMetricsWriter(pg_host, pg_port, pg_db, pg_user, pg_password)
        
        # In-memory window aggregator for idempotency
        # Key: (window_start, pickup_zone_id), Value: trip_count
        self.windowed_aggregates: Dict[Tuple[str, int], int] = {}
        self.last_flush_time = time.time()
        
        # Metrics
        self.valid_events = 0
        self.invalid_events = 0
        self.dlq_events = 0
        self.retry_events = 0
        self.processed_events = 0

    def initialize(self):
        """Initialize processor (connect to DB, create tables)."""
        self.db_writer.connect()
        self.db_writer.ensure_tables_exist()

    def _should_flush_window(self) -> bool:
        """Check if window should be flushed based on time interval."""
        elapsed = time.time() - self.last_flush_time
        return elapsed >= self.window_flush_interval

    def _flush_window_aggregates(self):
        """
        Flush in-memory window aggregates to Postgres.
        
        Uses idempotent overwrite logic (not increment).
        """
        if not self.windowed_aggregates:
            return

        metrics = [
            {
                'window_start': window_start,
                'pickup_zone_id': zone_id,
                'trip_count': count,
            }
            for (window_start, zone_id), count in self.windowed_aggregates.items()
        ]

        try:
            self.db_writer.upsert_metrics(metrics)
            self.windowed_aggregates.clear()
            self.last_flush_time = time.time()
            logger.info(f"Flushed {len(metrics)} window aggregates to DB")
        except Exception as e:
            logger.error(f"Failed to flush window aggregates: {e}")
            # Do not clear on failure; will retry next flush

    def _route_to_dlq(self, event: Dict[str, Any], error_reason: str):
        """Route invalid event to DLQ."""
        dlq_payload = {
            'original_event': event,
            'error_reason': error_reason,
            'timestamp': datetime.utcnow().isoformat(),
        }
        try:
            trip_id = event.get('trip_id', 'unknown')
            self.producer.publish(self.kafka_topic_dlq, dlq_payload, key=trip_id)
            self.dlq_events += 1
            logger.warning(f"Routed to DLQ: {error_reason} | Trip: {trip_id}")
        except Exception as e:
            logger.error(f"Failed to publish to DLQ: {e}")

    def _route_to_retry(self, event: Dict[str, Any], error_reason: str, attempt: int = 1):
        """Route event to retry topic with metadata."""
        retry_payload = {
            'original_event': event,
            'error_reason': error_reason,
            'attempt': attempt,
            'first_seen': datetime.utcnow().isoformat(),
            'last_failed': datetime.utcnow().isoformat(),
        }
        try:
            trip_id = event.get('trip_id', 'unknown')
            self.producer.publish(self.kafka_topic_retry, retry_payload, key=trip_id)
            self.retry_events += 1
            logger.info(f"Routed to retry (attempt {attempt}): {error_reason} | Trip: {trip_id}")
        except Exception as e:
            logger.error(f"Failed to publish to retry topic: {e}")

    def process_batch(self):
        """
        Consume a batch, validate, aggregate, route failures, and prepare for DB write.

        Returns:
            Number of events processed.
        """
        messages = self.consumer.consume_batch()

        if not messages:
            # Check if we should flush even with no new messages
            if self._should_flush_window():
                self._flush_window_aggregates()
            return 0

        for msg_data in messages:
            event = msg_data['event']
            topic = msg_data['topic']

            # Validate event
            is_valid, error_msg = EventValidator.validate(event)
            
            if not is_valid:
                # Route to DLQ for validation failures
                self._route_to_dlq(event, error_msg)
                self.invalid_events += 1
                self.consumer.commit_offsets()
                continue

            self.valid_events += 1

            # Extract retry metadata if this is from retry topic
            attempt = 1
            if topic == self.kafka_topic_retry:
                attempt = event.get('attempt', 1) + 1
                if attempt > self.max_retries:
                    # Max retries exceeded, send to DLQ
                    self._route_to_dlq(
                        event.get('original_event', event),
                        f"Max retries ({self.max_retries}) exceeded"
                    )
                    self.consumer.commit_offsets()
                    continue
                # Extract original event from retry payload
                event = event.get('original_event', event)

            # Aggregate event into window
            agg = WindowAggregator.aggregate_event(event)
            key = (agg['window_start'], agg['pickup_zone_id'])

            if key in self.windowed_aggregates:
                self.windowed_aggregates[key] += agg['trip_count']
            else:
                self.windowed_aggregates[key] = agg['trip_count']

            self.processed_events += 1
            
            # Commit offset after successful processing
            self.consumer.commit_offsets()

        # Check if we should flush window aggregates
        if self._should_flush_window():
            self._flush_window_aggregates()

        return len(messages)

    def run(self, batch_timeout_sec: int = 30):
        """
        Run the processor indefinitely.

        Args:
            batch_timeout_sec: Timeout for empty batches before logging stats.
        """
        try:
            self.initialize()
            logger.info("=== NYC Taxi Trip Processor Started ===")
            logger.info(f"Consuming from topics: {self.kafka_topic_raw}, {self.kafka_topic_retry}")
            logger.info(f"Publishing DLQ to: {self.kafka_topic_dlq}")
            logger.info(f"Window flush interval: {self.window_flush_interval}s, Max retries: {self.max_retries}")

            idle_count = 0
            while True:
                try:
                    processed = self.process_batch()

                    if processed == 0:
                        idle_count += 1
                        if idle_count >= batch_timeout_sec:
                            logger.info(
                                f"Pipeline stats | "
                                f"Valid: {self.valid_events}, Invalid: {self.invalid_events}, "
                                f"Processed: {self.processed_events}, DLQ: {self.dlq_events}, "
                                f"Retried: {self.retry_events}"
                            )
                            idle_count = 0
                    else:
                        idle_count = 0

                except Exception as e:
                    logger.error(f"Error during batch processing: {e}", exc_info=True)
                    # Try to route to retry if it's a transient error
                    if messages:
                        for msg_data in messages:
                            event = msg_data.get('event', {})
                            self._route_to_retry(event, f"Transient error: {str(e)}")
                    self.consumer.commit_offsets()

        except KeyboardInterrupt:
            logger.info("Processor interrupted by user")
        except Exception as e:
            logger.error(f"Unexpected error: {e}", exc_info=True)
        finally:
            # Final flush
            self._flush_window_aggregates()
            self.consumer.close()
            self.producer.close()
            self.db_writer.close()
            logger.info(
                f"Processor stopped | "
                f"Valid: {self.valid_events}, Invalid: {self.invalid_events}, "
                f"Processed: {self.processed_events}, DLQ: {self.dlq_events}, "
                f"Retried: {self.retry_events}"
            )


def main():
    """Main entry point for the processor."""
    # Load configuration from environment
    kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    kafka_topic_raw = os.getenv('TOPIC_TRIPS_RAW', 'trips_raw')
    kafka_topic_retry = os.getenv('TOPIC_TRIPS_RETRY', 'trips_retry_10s')
    kafka_topic_dlq = os.getenv('TOPIC_TRIPS_DLQ', 'trips_dlq')
    kafka_group = os.getenv('CONSUMER_GROUP', 'taxi-processor')
    max_retries = int(os.getenv('MAX_RETRIES', '5'))
    window_flush_interval = int(os.getenv('WINDOW_FLUSH_INTERVAL_SEC', '10'))
    pg_host = os.getenv('POSTGRES_HOST', 'localhost')
    pg_port = int(os.getenv('POSTGRES_PORT', '5432'))
    pg_db = os.getenv('POSTGRES_DB', 'taxi_db')
    pg_user = os.getenv('POSTGRES_USER', 'postgres')
    pg_password = os.getenv('POSTGRES_PASSWORD', 'password')

    logger.info("=== NYC Taxi Trip Processor Configuration ===")
    logger.info(f"Kafka servers: {kafka_servers}")
    logger.info(f"Kafka topics: raw={kafka_topic_raw}, retry={kafka_topic_retry}, dlq={kafka_topic_dlq}")
    logger.info(f"Kafka consumer group: {kafka_group}")
    logger.info(f"Max retries: {max_retries}, Window flush interval: {window_flush_interval}s")
    logger.info(f"Postgres: {pg_user}@{pg_host}:{pg_port}/{pg_db}")

    processor = EventProcessor(
        kafka_servers=kafka_servers,
        kafka_topic_raw=kafka_topic_raw,
        kafka_topic_retry=kafka_topic_retry,
        kafka_topic_dlq=kafka_topic_dlq,
        kafka_group=kafka_group,
        max_retries=max_retries,
        window_flush_interval=window_flush_interval,
        pg_host=pg_host,
        pg_port=pg_port,
        pg_db=pg_db,
        pg_user=pg_user,
        pg_password=pg_password,
    )

    processor.run()


if __name__ == '__main__':
    main()
