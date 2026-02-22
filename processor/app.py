"""
NYC Taxi Trip Event Processor

Consumes trip events from Kafka, validates them, aggregates by zone and time window,
and writes minute-level demand metrics to Postgres.

Configuration via environment variables:
- KAFKA_BOOTSTRAP_SERVERS: Kafka broker addresses (default: localhost:9092)
- TOPIC_TRIPS_RAW: Kafka topic name (default: trips_raw)
- CONSUMER_GROUP: Consumer group ID (default: taxi-processor)
- POSTGRES_HOST: Postgres hostname (default: localhost)
- POSTGRES_PORT: Postgres port (default: 5432)
- POSTGRES_DB: Database name (default: taxi_db)
- POSTGRES_USER: Database user (default: postgres)
- POSTGRES_PASSWORD: Database password (default: password)
"""

import json
import logging
import os
from datetime import datetime
from typing import Dict, Any, Optional, List
import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Consumer, KafkaError, OFFSET_BEGINNING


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
        Upsert aggregated metrics into demand_1min table.

        Args:
            metrics: List of aggregated metric dictionaries.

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
        SET trip_count = demand_1min.trip_count + EXCLUDED.trip_count,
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
            logger.info(f"Upserted {len(metrics)} metric records")
        except psycopg2.Error as e:
            logger.error(f"Failed to upsert metrics: {e}")
            self.conn.rollback()
            raise


class KafkaConsumerService:
    """Handles consuming events from Kafka."""

    def __init__(self, bootstrap_servers: str, topic: str, group_id: str):
        """
        Initialize Kafka consumer.

        Args:
            bootstrap_servers: Comma-separated Kafka broker addresses.
            topic: Topic to consume from.
            group_id: Consumer group ID.
        """
        self.topic = topic
        self.group_id = group_id
        self.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False,  # Manual commit after processing
        })
        self.consumer.subscribe([topic])
        logger.info(f"Initialized Kafka consumer for topic '{topic}' in group '{group_id}'")

    def consume_batch(self, timeout_ms: int = 1000, max_messages: int = 100) -> List[Dict[str, Any]]:
        """
        Consume a batch of messages from Kafka.

        Args:
            timeout_ms: Timeout in milliseconds.
            max_messages: Maximum messages to consume.

        Returns:
            List of parsed event messages.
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
    """Main processor orchestrating consumption, validation, aggregation, and writing."""

    def __init__(
        self,
        kafka_servers: str,
        kafka_topic: str,
        kafka_group: str,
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
            kafka_topic: Kafka topic to consume.
            kafka_group: Consumer group ID.
            pg_host: Postgres hostname.
            pg_port: Postgres port.
            pg_db: Postgres database name.
            pg_user: Postgres username.
            pg_password: Postgres password.
        """
        self.consumer = KafkaConsumerService(kafka_servers, kafka_topic, kafka_group)
        self.db_writer = PostgresMetricsWriter(pg_host, pg_port, pg_db, pg_user, pg_password)
        self.valid_events = 0
        self.invalid_events = 0

    def initialize(self):
        """Initialize processor (connect to DB, create tables)."""
        self.db_writer.connect()
        self.db_writer.ensure_tables_exist()

    def process_batch(self):
        """
        Consume a batch, validate, aggregate, and write to DB.

        Returns:
            Number of events processed.
        """
        messages = self.consumer.consume_batch()

        if not messages:
            return 0

        aggregated_metrics: Dict[tuple, Dict[str, Any]] = {}

        for msg_data in messages:
            event = msg_data['event']

            # Validate event
            is_valid, error_msg = EventValidator.validate(event)
            if not is_valid:
                logger.warning(f"Invalid event: {error_msg} | Event: {event}")
                self.invalid_events += 1
                continue

            self.valid_events += 1

            # Aggregate event
            agg = WindowAggregator.aggregate_event(event)
            key = (agg['window_start'], agg['pickup_zone_id'])

            if key in aggregated_metrics:
                aggregated_metrics[key]['trip_count'] += agg['trip_count']
            else:
                aggregated_metrics[key] = agg

        # Write to database
        if aggregated_metrics:
            metrics_list = list(aggregated_metrics.values())
            try:
                self.db_writer.upsert_metrics(metrics_list)
                # Only commit offsets after successful DB write
                self.consumer.commit_offsets()
            except Exception as e:
                logger.error(f"Failed to write metrics to DB: {e}")
                return len(messages)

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

            idle_count = 0
            while True:
                processed = self.process_batch()

                if processed == 0:
                    idle_count += 1
                    if idle_count >= batch_timeout_sec:
                        logger.info(
                            f"Processed {self.valid_events} valid, "
                            f"{self.invalid_events} invalid events"
                        )
                        idle_count = 0
                else:
                    idle_count = 0

        except KeyboardInterrupt:
            logger.info("Processor interrupted by user")
        except Exception as e:
            logger.error(f"Unexpected error: {e}", exc_info=True)
        finally:
            self.consumer.close()
            self.db_writer.close()
            logger.info(
                f"Processor stopped | "
                f"Valid: {self.valid_events}, Invalid: {self.invalid_events}"
            )


def main():
    """Main entry point for the processor."""
    # Load configuration from environment
    kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    kafka_topic = os.getenv('TOPIC_TRIPS_RAW', 'trips_raw')
    kafka_group = os.getenv('CONSUMER_GROUP', 'taxi-processor')
    pg_host = os.getenv('POSTGRES_HOST', 'localhost')
    pg_port = int(os.getenv('POSTGRES_PORT', '5432'))
    pg_db = os.getenv('POSTGRES_DB', 'taxi_db')
    pg_user = os.getenv('POSTGRES_USER', 'postgres')
    pg_password = os.getenv('POSTGRES_PASSWORD', 'password')

    logger.info("=== NYC Taxi Trip Processor Configuration ===")
    logger.info(f"Kafka servers: {kafka_servers}")
    logger.info(f"Kafka topic: {kafka_topic}")
    logger.info(f"Kafka consumer group: {kafka_group}")
    logger.info(f"Postgres: {pg_user}@{pg_host}:{pg_port}/{pg_db}")

    processor = EventProcessor(
        kafka_servers=kafka_servers,
        kafka_topic=kafka_topic,
        kafka_group=kafka_group,
        pg_host=pg_host,
        pg_port=pg_port,
        pg_db=pg_db,
        pg_user=pg_user,
        pg_password=pg_password,
    )

    processor.run()


if __name__ == '__main__':
    main()
