# Sample Data: NYC Taxi Trips

This directory contains sample CSV data for the producer to read and publish as events.

## File: nyc_taxi_sample.csv

A small sample of NYC taxi trip data with the following columns:

| Column | Type | Description |
|--------|------|-------------|
| trip_id | String | Unique trip identifier |
| pickup_datetime | DateTime | Trip pickup timestamp (YYYY-MM-DD HH:MM:SS) |
| pickup_zone_id | Integer | NYC taxi zone ID (1-263) |
| passenger_count | Integer | Number of passengers |
| trip_distance | Float | Trip distance in miles |
| payment_type | String | Payment method (credit, cash) |
| fare_amount | Float | Fare amount in USD |

## Format

```csv
trip_id,pickup_datetime,pickup_zone_id,passenger_count,trip_distance,payment_type,fare_amount
trip_001,2024-02-21 08:15:30,42,2,5.3,credit,23.50
trip_002,2024-02-21 08:16:45,1,1,0.8,cash,7.50
```

## Using Different Data

To use real or larger datasets:

1. **Real NYC Taxi Data**: Download from NYC Taxi & Limousine Commission
   - https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
   - Format as CSV with the columns above

2. **Synthetic Generation**: The producer automatically generates synthetic events if the CSV file is not found

3. **Load Sample Data**:
   ```bash
   # For local development
   export CSV_PATH=sample_data/nyc_taxi_sample.csv
   
   # For Kubernetes (via ConfigMap)
   kubectl create configmap sample-data \
     --from-file=sample_data/nyc_taxi_sample.csv \
     -n taxi-streaming
   ```

## Data Size Recommendations

| Data Size | Events/File | Est. Storage | Use Case |
|-----------|-------------|--------------|----------|
| 1 KB | 10 | ~10 events | Demo, testing |
| 100 KB | 1,000 | ~1K events | Development |
| 10 MB | 100,000 | ~100K events | Integration test |
| 1 GB | 10,000,000 | ~10M events | Performance test |

## Performance Notes

- **CSV Reading**: Streaming (no memory limit on file size)
- **Default Rate**: 2 events/sec (configurable via `EVENTS_PER_SEC`)
- **Replay**: Set `EVENTS_PER_SEC` very high (e.g., 1000) for fast replay

---

For more information, see the [producer README](../producer/README.md).
