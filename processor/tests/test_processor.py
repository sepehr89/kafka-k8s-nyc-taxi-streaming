"""Unit tests for the processor module."""

import unittest
from datetime import datetime
from app import (
    EventValidator,
    WindowAggregator,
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


if __name__ == '__main__':
    unittest.main()
