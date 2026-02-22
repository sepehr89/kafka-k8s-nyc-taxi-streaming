"""Unit tests for the producer module."""

import unittest
from datetime import datetime
from app import EventSchema, SyntheticEventGenerator, EventRateLimiter


class TestEventSchema(unittest.TestCase):
    """Tests for EventSchema class."""

    def test_from_csv_row_valid(self):
        """Test conversion of a valid CSV row to event."""
        row = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            'pickup_zone_id': '42',
            'passenger_count': '2',
            'trip_distance': '5.5',
            'payment_type': 'credit',
            'fare_amount': '25.50',
        }
        event = EventSchema.from_csv_row(row)

        self.assertEqual(event['trip_id'], 'trip_001')
        self.assertEqual(event['pickup_zone_id'], 42)
        self.assertEqual(event['passenger_count'], 2)
        self.assertAlmostEqual(event['trip_distance'], 5.5)
        self.assertAlmostEqual(event['fare_amount'], 25.50)
        self.assertIn('timestamp_utc', event)

    def test_from_csv_row_missing_field(self):
        """Test that missing required field raises ValueError."""
        row = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            # missing pickup_zone_id
        }
        with self.assertRaises(ValueError):
            EventSchema.from_csv_row(row)

    def test_from_csv_row_invalid_type(self):
        """Test that invalid type conversion raises ValueError."""
        row = {
            'trip_id': 'trip_001',
            'pickup_datetime': '2024-02-21 08:00:00',
            'pickup_zone_id': 'not_a_number',  # Should be int
            'passenger_count': '2',
            'trip_distance': '5.5',
            'payment_type': 'credit',
            'fare_amount': '25.50',
        }
        with self.assertRaises(ValueError):
            EventSchema.from_csv_row(row)

    def test_synthetic_event(self):
        """Test synthetic event generation."""
        event = EventSchema.synthetic_event(event_id=1)

        self.assertIn('trip_id', event)
        self.assertTrue(event['trip_id'].startswith('synthetic-'))
        self.assertIn('pickup_zone_id', event)
        self.assertIn('passenger_count', event)
        self.assertGreaterEqual(event['passenger_count'], 1)
        self.assertLessEqual(event['passenger_count'], 6)

    def test_synthetic_event_zone_distribution(self):
        """Test that synthetic events cover multiple zones."""
        zones = set()
        for i in range(100):
            event = EventSchema.synthetic_event(i)
            zones.add(event['pickup_zone_id'])

        # Should generate events for multiple zones
        self.assertGreater(len(zones), 10)


class TestSyntheticEventGenerator(unittest.TestCase):
    """Tests for SyntheticEventGenerator class."""

    def test_generate_events_count(self):
        """Test that generator produces correct number of events."""
        generator = SyntheticEventGenerator(max_events=10)
        events = list(generator.generate_events())

        self.assertEqual(len(events), 10)

    def test_generate_events_unique_ids(self):
        """Test that generated events have unique IDs."""
        generator = SyntheticEventGenerator(max_events=20)
        events = list(generator.generate_events())
        trip_ids = [e['trip_id'] for e in events]

        # All trip_ids should be unique
        self.assertEqual(len(trip_ids), len(set(trip_ids)))


class TestEventRateLimiter(unittest.TestCase):
    """Tests for EventRateLimiter class."""

    def test_rate_limiter_initialization(self):
        """Test rate limiter initialization."""
        limiter = EventRateLimiter(events_per_sec=2)

        self.assertAlmostEqual(limiter.interval, 0.5)

    def test_rate_limiter_minimum_rate(self):
        """Test that minimum rate is enforced."""
        limiter = EventRateLimiter(events_per_sec=0.01)

        # Should be clamped to at least 0.1 events/sec
        self.assertLessEqual(limiter.interval, 10.0)

    def test_rate_limiter_wait_logic(self):
        """Test that wait logic initializes correctly."""
        limiter = EventRateLimiter(events_per_sec=10)
        self.assertIsNone(limiter.last_event_time)

        # First wait should not sleep much
        limiter.wait()
        self.assertIsNotNone(limiter.last_event_time)


if __name__ == '__main__':
    unittest.main()
