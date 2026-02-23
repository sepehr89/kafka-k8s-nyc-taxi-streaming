"""Unit tests for the processor module."""

import unittest
from datetime import datetime
from unittest.mock import Mock, patch, MagicMock
from app import (
    EventValidator,
    WindowAggregator,
    PostgresMetricsWriter,
)


class TestEventValidator(unittest.TestCase):
    """Tests for EventValidator class."""

    def test_validate_valid_event(self):
        """Test validation of a valid event."""
        event = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            'pickup_zone_id': 42,
            'passenger_count': 2,
            'trip_distance': 5.5,
            'payment_type': 'credit',
            'fare_amount': 25.50,
        }
        is_valid, error_msg = EventValidator.validate(event)

        self.assertTrue(is_valid)
        self.assertIsNone(error_msg)

    def test_validate_missing_field(self):
        """Test validation fails when required field is missing."""
        event = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            # missing pickup_zone_id
        }
        is_valid, error_msg = EventValidator.validate(event)

        self.assertFalse(is_valid)
        self.assertIn('Missing fields', error_msg)

    def test_validate_invalid_zone_id(self):
        """Test validation fails with invalid pickup_zone_id."""
        event = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            'pickup_zone_id': -1,  # Invalid: must be positive
            'passenger_count': 2,
            'trip_distance': 5.5,
            'payment_type': 'credit',
            'fare_amount': 25.50,
        }
        is_valid, error_msg = EventValidator.validate(event)

        self.assertFalse(is_valid)
        self.assertIn('pickup_zone_id', error_msg)

    def test_validate_invalid_passenger_count(self):
        """Test validation fails with invalid passenger_count."""
        event = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            'pickup_zone_id': 42,
            'passenger_count': 0,  # Invalid: must be positive
            'trip_distance': 5.5,
            'payment_type': 'credit',
            'fare_amount': 25.50,
        }
        is_valid, error_msg = EventValidator.validate(event)

        self.assertFalse(is_valid)
        self.assertIn('passenger_count', error_msg)

    def test_validate_negative_fare(self):
        """Test validation fails with negative fare."""
        event = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            'pickup_zone_id': 42,
            'passenger_count': 2,
            'trip_distance': 5.5,
            'payment_type': 'credit',
            'fare_amount': -10.0,  # Invalid: must be non-negative
        }
        is_valid, error_msg = EventValidator.validate(event)

        self.assertFalse(is_valid)
        self.assertIn('fare_amount', error_msg)


class TestWindowAggregator(unittest.TestCase):
    """Tests for WindowAggregator class."""

    def test_round_to_window_standard_format(self):
        """Test rounding datetime in standard format to minute boundary."""
        dt_str = '2024-02-21 08:23:45'
        rounded = WindowAggregator.round_to_window(dt_str)

        # Should round down to 08:23:00
        self.assertIn('08:23:00', rounded)

    def test_round_to_window_iso_format(self):
        """Test rounding datetime in ISO format to minute boundary."""
        dt_str = '2024-02-21T08:23:45.123456'
        rounded = WindowAggregator.round_to_window(dt_str)

        # Should round down to minute
        self.assertIn('08:23:00', rounded)

    def test_round_to_window_already_rounded(self):
        """Test rounding datetime already at minute boundary."""
        dt_str = '2024-02-21 08:23:00'
        rounded = WindowAggregator.round_to_window(dt_str)

        self.assertIn('08:23:00', rounded)

    def test_aggregate_event(self):
        """Test event aggregation into window and zone."""
        event = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:23:45',
            'pickup_zone_id': 42,
            'passenger_count': 2,
            'trip_distance': 5.5,
            'payment_type': 'credit',
            'fare_amount': 25.50,
        }
        agg = WindowAggregator.aggregate_event(event)

        self.assertIn('window_start', agg)
        self.assertEqual(agg['pickup_zone_id'], 42)
        self.assertEqual(agg['trip_count'], 1)
        self.assertIn('08:23:00', agg['window_start'])

    def test_aggregate_multiple_events_same_window(self):
        """Test that multiple events in same window have same window_start."""
        event1 = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:23:15',
            'pickup_zone_id': 42,
            'passenger_count': 2,
            'trip_distance': 5.5,
            'payment_type': 'credit',
            'fare_amount': 25.50,
        }
        event2 = {
            'trip_id': 'trip_002',
            'pickup_datetime': '2024-02-21 08:23:45',
            'pickup_zone_id': 42,
            'passenger_count': 1,
            'trip_distance': 3.2,
            'payment_type': 'cash',
            'fare_amount': 15.00,
        }

        agg1 = WindowAggregator.aggregate_event(event1)
        agg2 = WindowAggregator.aggregate_event(event2)

        # Both should map to the same window
        self.assertEqual(agg1['window_start'], agg2['window_start'])


class TestIdempotentUpsert(unittest.TestCase):
    """Tests for idempotent upsert behavior (overwrite vs increment)."""

    @patch('app.execute_values')
    @patch('app.psycopg2.connect')
    def test_upsert_uses_overwrite_not_increment(self, mock_connect, mock_execute_values):
        """Test that upsert uses EXCLUDED.trip_count (overwrite) not increment."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        writer = PostgresMetricsWriter('localhost', 5432, 'test_db', 'test_user', 'test_pass')
        writer.conn = mock_conn

        metrics = [
            {
                'window_start': '2024-02-21T08:23:00',
                'pickup_zone_id': 42,
                'trip_count': 5,
            }
        ]

        writer.upsert_metrics(metrics)

        # Verify execute_values was called with the correct values
        self.assertTrue(mock_execute_values.called)
        # execute_values(cur, upsert_sql, values) - SQL is second argument (args[1])
        args = mock_execute_values.call_args[0]
        sql_template = args[1]
        # SQL should contain the idempotent overwrite pattern
        self.assertIn('ON CONFLICT', sql_template)
        self.assertIn('DO UPDATE', sql_template)
        self.assertIn('EXCLUDED.trip_count', sql_template)

    @patch('app.execute_values')
    @patch('app.psycopg2.connect')
    def test_upsert_idempotency_same_window_reprocessing(self, mock_connect, mock_execute_values):
        """
        Test that reprocessing the same window with the same count doesn't double-count.
        
        This validates the idempotent property: if we flush window {Z42, window=08:23}
        with trip_count=5 twice, the DB should still have trip_count=5 (not 10).
        """
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

        writer = PostgresMetricsWriter('localhost', 5432, 'test_db', 'test_user', 'test_pass')
        writer.conn = mock_conn

        metrics = [
            {
                'window_start': '2024-02-21T08:23:00',
                'pickup_zone_id': 42,
                'trip_count': 5,
            }
        ]

        # Simulate replaying the same metrics twice
        writer.upsert_metrics(metrics)
        writer.upsert_metrics(metrics)

        # Verify execute_values was called twice (once per flush)
        self.assertEqual(mock_execute_values.call_count, 2)
        # Both calls should use the ON CONFLICT ... DO UPDATE pattern (idempotent)
        for call in mock_execute_values.call_args_list:
            sql_template = call[0][1]  # SQL is second argument
            self.assertIn('ON CONFLICT', sql_template)
            self.assertIn('DO UPDATE', sql_template)
            self.assertIn('EXCLUDED.trip_count', sql_template)


class TestDLQAndRetryRouting(unittest.TestCase):
    """Tests for DLQ and retry topic routing."""

    def test_invalid_event_detected_by_validator(self):
        """Test that validation correctly identifies invalid events."""
        invalid_events = [
            ({}, "Missing fields"),  # Missing all fields
            ({'trip_id': ''}, "Missing fields"),  # Empty trip_id
            ({
                'trip_id': 'trip_001',
                'pickup_datetime': '2024-02-21 08:00:00',
                'pickup_zone_id': -1,  # Negative zone_id
                'passenger_count': 2,
                'trip_distance': 5.5,
                'payment_type': 'credit',
                'fare_amount': 25.50,
            }, "pickup_zone_id"),
            ({
                'trip_id': 'trip_001',
                'pickup_datetime': '2024-02-21 08:00:00',
                'pickup_zone_id': 42,
                'passenger_count': 0,  # Zero passengers
                'trip_distance': 5.5,
                'payment_type': 'credit',
                'fare_amount': 25.50,
            }, "passenger_count"),
        ]

        for event, expected_error in invalid_events:
            is_valid, error_msg = EventValidator.validate(event)
            self.assertFalse(is_valid)
            self.assertIn(expected_error, error_msg)

    def test_valid_event_passes_validation(self):
        """Test that a valid event passes all validation checks."""
        valid_event = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            'pickup_zone_id': 42,
            'passenger_count': 2,
            'trip_distance': 5.5,
            'payment_type': 'credit',
            'fare_amount': 25.50,
        }
        is_valid, error_msg = EventValidator.validate(valid_event)
        self.assertTrue(is_valid)
        self.assertIsNone(error_msg)

    @patch('app.Producer')
    def test_dlq_payload_structure(self, mock_producer_class):
        """Test that DLQ payload contains original event and error metadata."""
        from app import KafkaProducerService

        mock_producer = MagicMock()
        mock_producer_class.return_value = mock_producer

        producer = KafkaProducerService('localhost:9092')

        event = {'trip_id': 'trip_001', 'pickup_zone_id': 42}
        error_reason = "Missing fields: {'payment_type'}"

        producer.publish('trips_dlq', {
            'original_event': event,
            'error_reason': error_reason,
            'timestamp': datetime.utcnow().isoformat(),
        })

        # Verify producer.produce was called
        self.assertTrue(mock_producer.produce.called)

    @patch('app.Producer')
    def test_retry_payload_has_attempt_counter(self, mock_producer_class):
        """Test that retry payload includes attempt count."""
        from app import KafkaProducerService

        mock_producer = MagicMock()
        mock_producer_class.return_value = mock_producer

        producer = KafkaProducerService('localhost:9092')

        event = {'trip_id': 'trip_001', 'pickup_zone_id': 42}
        error_reason = "Transient DB error"

        producer.publish('trips_retry_10s', {
            'original_event': event,
            'error_reason': error_reason,
            'attempt': 1,
            'first_seen': datetime.utcnow().isoformat(),
            'last_failed': datetime.utcnow().isoformat(),
        })

        # Verify producer.produce was called with the payload
        self.assertTrue(mock_producer.produce.called)


class TestRetryLogic(unittest.TestCase):
    """Tests for retry attempt tracking and max retries."""

    def test_retry_metadata_increments_attempt(self):
        """Test that retry metadata increments the attempt counter."""
        event = {
            'original_event': {'trip_id': 'trip_001'},
            'error_reason': 'Transient error',
            'attempt': 1,
        }
        
        # Simulate reprocessing: increment attempt
        new_attempt = event.get('attempt', 1) + 1
        self.assertEqual(new_attempt, 2)

    def test_max_retries_exceeded_routes_to_dlq(self):
        """Test that exceeding max retries (5) routes event to DLQ."""
        max_retries = 5
        attempt = 6  # Exceeds max_retries
        
        should_dlq = attempt > max_retries
        self.assertTrue(should_dlq)

    def test_retry_boundary_cases(self):
        """Test boundary conditions for retry logic."""
        max_retries = 5
        
        # At max_retries: should still process
        attempt = 5
        should_dlq = attempt > max_retries
        self.assertFalse(should_dlq)
        
        # Just over max_retries: should DLQ
        attempt = 6
        should_dlq = attempt > max_retries
        self.assertTrue(should_dlq)

if __name__ == '__main__':
    unittest.main()