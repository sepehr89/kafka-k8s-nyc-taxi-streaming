"""
NYC Taxi Trip Event Producer

Reads from a sample CSV file (or generates synthetic events) and publishes
trip events to a Kafka topic at a configurable rate.

Configuration via environment variables:
- KAFKA_BOOTSTRAP_SERVERS: Kafka broker addresses (default: localhost:9092)
- TOPIC_TRIPS_RAW: Kafka topic name (default: trips_raw)
- EVENTS_PER_SEC: Event publishing rate (default: 1)
- CSV_PATH: Path to NYC taxi sample CSV (default: sample_data/nyc_taxi_sample.csv)
"""

import json
import csv
import time
import logging
import os
from datetime import datetime
from typing import Iterator, Dict, Any
from confluent_kafka import Producer
from confluent_kafka.error import KafkaError


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class EventSchema:
    """Validates and transforms trip rows into standardized events."""

    REQUIRED_FIELDS = {
        'trip_id', 'pickup_datetime', 'pickup_zone_id',
        'passenger_count', 'trip_distance', 'payment_type', 'fare_amount'
    }

    @staticmethod
    def from_csv_row(row: Dict[str, str]) -> Dict[str, Any]:
        """
        Convert a CSV row to an event JSON object.

        Args:
            row: Dictionary representing one CSV row.

        Returns:
            Event dictionary with normalized types.

        Raises:
            ValueError: If required fields are missing or conversion fails.
        """
        try:
            event = {
                'trip_id': str(row['trip_id']),
                'pickup_datetime': str(row['pickup_datetime']),
                'pickup_zone_id': int(row['pickup_zone_id']),
                'passenger_count': int(row['passenger_count']),
                'trip_distance': float(row['trip_distance']),
                'payment_type': str(row['payment_type']),
                'fare_amount': float(row['fare_amount']),
                'timestamp_utc': datetime.utcnow().isoformat(),
            }
            return event
        except (KeyError, ValueError, TypeError) as e:
            raise ValueError(f"Failed to convert row: {e}")

    @staticmethod
    def synthetic_event(event_id: int) -> Dict[str, Any]:
        """
        Generate a synthetic trip event (used if CSV is unavailable).

        Args:
            event_id: Unique event identifier.

        Returns:
            Synthetic event dictionary.
        """
        return {
            'trip_id': f'synthetic-{event_id}',
            'pickup_datetime': datetime.utcnow().isoformat(),
            'pickup_zone_id': 1 + (event_id % 263),  # NYC has ~263 zones
            'passenger_count': 1 + (event_id % 6),
            'trip_distance': 0.5 + (event_id % 20),
            'payment_type': 'credit' if event_id % 2 == 0 else 'cash',
            'fare_amount': 5.0 + (event_id % 50),
            'timestamp_utc': datetime.utcnow().isoformat(),
        }


class CSVEventReader:
    """Reads trip events from a CSV file."""

    def __init__(self, csv_path: str):
        """
        Initialize the CSV reader.

        Args:
            csv_path: Path to the CSV file.
        """
        self.csv_path = csv_path
        self.file_handle = None
        self.reader = None

    def open(self):
        """Open the CSV file for reading."""
        try:
            self.file_handle = open(self.csv_path, 'r')
            self.reader = csv.DictReader(self.file_handle)
            logger.info(f"Opened CSV file: {self.csv_path}")
        except FileNotFoundError:
            logger.warning(f"CSV file not found: {self.csv_path}")
            raise

    def close(self):
        """Close the CSV file."""
        if self.file_handle:
            self.file_handle.close()
            logger.info("Closed CSV file")

    def read_events(self) -> Iterator[Dict[str, Any]]:
        """
        Iterate over events from the CSV file.

        Yields:
            Event dictionaries.
        """
        try:
            self.open()
            for row in self.reader:
                try:
                    event = EventSchema.from_csv_row(row)
                    yield event
                except ValueError as e:
                    logger.warning(f"Skipping invalid row: {e}")
        finally:
            self.close()


class SyntheticEventGenerator:
    """Generates synthetic trip events."""

    def __init__(self, max_events: int = 10000):
        """
        Initialize the synthetic event generator.

        Args:
            max_events: Maximum number of events to generate.
        """
        self.max_events = max_events
        self.event_count = 0

    def generate_events(self) -> Iterator[Dict[str, Any]]:
        """
        Generate synthetic events indefinitely.

        Yields:
            Synthetic event dictionaries.
        """
        event_id = 0
        while event_id < self.max_events:
            yield EventSchema.synthetic_event(event_id)
            event_id += 1
        logger.info("Synthetic event generation completed")


class KafkaProducerService:
    """Handles publishing events to Kafka."""

    def __init__(self, bootstrap_servers: str, topic: str):
        """
        Initialize the Kafka producer.

        Args:
            bootstrap_servers: Comma-separated Kafka broker addresses.
            topic: Kafka topic name.
        """
        self.topic = topic
        self.producer = Producer({
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'taxi-producer',
        })
        logger.info(f"Initialized Kafka producer for topic: {topic}")

    def delivery_report(self, err: KafkaError, msg):
        """
        Callback for delivery reports.

        Args:
            err: KafkaError if failed, None if successful.
            msg: ProducerRecord message.
        """
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(
                f"Message delivered to {msg.topic()} "
                f"[{msg.partition()}] at offset {msg.offset()}"
            )

    def publish_event(self, event: Dict[str, Any]):
        """
        Publish an event to Kafka.

        Args:
            event: Event dictionary to publish.
        """
        try:
            event_json = json.dumps(event)
            self.producer.produce(
                self.topic,
                value=event_json.encode('utf-8'),
                callback=self.delivery_report
            )
            self.producer.poll(0)
        except Exception as e:
            logger.error(f"Failed to publish event: {e}")

    def flush(self):
        """Flush pending messages."""
        self.producer.flush()


class EventRateLimiter:
    """Controls the rate at which events are published."""

    def __init__(self, events_per_sec: float):
        """
        Initialize the rate limiter.

        Args:
            events_per_sec: Target events per second.
        """
        self.events_per_sec = max(0.1, events_per_sec)
        self.interval = 1.0 / self.events_per_sec
        self.last_event_time = None

    def wait(self):
        """Sleep to maintain the target rate."""
        now = time.time()
        if self.last_event_time is None:
            self.last_event_time = now
            return

        elapsed = now - self.last_event_time
        if elapsed < self.interval:
            time.sleep(self.interval - elapsed)
        self.last_event_time = time.time()


def main():
    """Main entry point for the producer."""
    # Load configuration from environment
    kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic = os.getenv('TOPIC_TRIPS_RAW', 'trips_raw')
    events_per_sec = float(os.getenv('EVENTS_PER_SEC', '1'))
    csv_path = os.getenv('CSV_PATH', 'sample_data/nyc_taxi_sample.csv')

    logger.info("=== NYC Taxi Trip Producer ===")
    logger.info(f"Kafka servers: {kafka_servers}")
    logger.info(f"Topic: {topic}")
    logger.info(f"Events per second: {events_per_sec}")
    logger.info(f"CSV path: {csv_path}")

    # Initialize services
    producer = KafkaProducerService(kafka_servers, topic)
    rate_limiter = EventRateLimiter(events_per_sec)

    # Attempt to read from CSV; fall back to synthetic generation
    event_source = None
    try:
        csv_reader = CSVEventReader(csv_path)
        event_source = csv_reader.read_events()
        logger.info(f"Reading events from CSV: {csv_path}")
    except FileNotFoundError:
        logger.warning(f"CSV file not found, using synthetic event generation")
        generator = SyntheticEventGenerator()
        event_source = generator.generate_events()

    # Main loop: publish events
    try:
        event_count = 0
        for event in event_source:
            producer.publish_event(event)
            rate_limiter.wait()
            event_count += 1
            if event_count % 100 == 0:
                logger.info(f"Published {event_count} events")
    except KeyboardInterrupt:
        logger.info("Producer interrupted by user")
    except Exception as e:
        logger.error(f"Unexpected error: {e}", exc_info=True)
    finally:
        producer.flush()
        logger.info(f"Producer stopped after publishing {event_count} events")


if __name__ == '__main__':
    main()
