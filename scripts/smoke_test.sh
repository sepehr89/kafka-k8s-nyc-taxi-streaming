#!/bin/bash

# smoke_test.sh - Verify the deployment is working
# This script runs basic checks to ensure the pipeline is operational.

set -e

NAMESPACE="taxi-streaming"

echo "====================================="
echo "Running smoke tests"
echo "====================================="

echo ""
echo "1. Checking pod status..."
kubectl get pods -n "$NAMESPACE"

echo ""
echo "2. Checking if producer pod is running..."
if kubectl get pods -n "$NAMESPACE" -l app=producer | grep -q "producer"; then
    echo "✓ Producer pod found"
    echo "  Logs (last 10 lines):"
    kubectl logs -n "$NAMESPACE" -l app=producer --tail=10 || echo "  (No logs yet)"
else
    echo "✗ Producer pod not found"
fi

echo ""
echo "3. Checking if processor pod is running..."
if kubectl get pods -n "$NAMESPACE" -l app=processor | grep -q "processor"; then
    echo "✓ Processor pod found"
    echo "  Logs (last 10 lines):"
    kubectl logs -n "$NAMESPACE" -l app=processor --tail=10 || echo "  (No logs yet)"
else
    echo "✗ Processor pod not found"
fi

echo ""
echo "4. Checking Kafka connectivity..."
echo "  Setting up port-forward to Kafka... (in background)"
kubectl port-forward -n "$NAMESPACE" svc/kafka 9092:9092 &
PF_PID=$!
sleep 2

# Try to list topics
if command -v kafka-topics.sh &> /dev/null; then
    echo "  Listing Kafka topics..."
    kafka-topics.sh --bootstrap-server localhost:9092 --list || echo "  (Could not connect to Kafka)"
else
    echo "  (kafka-topics.sh not available, skipping Kafka topic check)"
fi

kill $PF_PID 2>/dev/null || true

echo ""
echo "5. Checking Postgres connectivity..."
echo "  Setting up port-forward to Postgres... (in background)"
kubectl port-forward -n "$NAMESPACE" svc/postgres-postgresql 5432:5432 &
PF_PID=$!
sleep 2

if command -v psql &> /dev/null; then
    echo "  Querying Postgres demand_1min table..."
    # Load password from .env file (never hardcode passwords!)
    if [ ! -f ../.env ]; then
        echo "  ✗ .env file not found - cannot read POSTGRES_PASSWORD"
    else
        source ../.env
        if [ -z "$POSTGRES_PASSWORD" ]; then
            echo "  ✗ POSTGRES_PASSWORD not set in .env file"
        else
            PGPASSWORD="$POSTGRES_PASSWORD" psql \
                -h localhost \
                -U postgres \
                -d taxi_db \
                -c "SELECT COUNT(*) as row_count FROM demand_1min LIMIT 1;" \
                2>/dev/null || echo "  (Could not connect to Postgres)"
        fi
    fi
else
    echo "  (psql not available, skipping Postgres check)"
fi

kill $PF_PID 2>/dev/null || true

echo ""
echo "====================================="
echo "Smoke tests completed"
echo "====================================="
echo ""
echo "Next steps:"
echo "1. Monitor logs:"
echo "   kubectl logs -n $NAMESPACE -f deployment/producer"
echo "   kubectl logs -n $NAMESPACE -f deployment/processor"
echo ""
echo "2. Query results:"
echo "   kubectl port-forward -n $NAMESPACE svc/postgres-postgresql 5432:5432"
echo "   psql -h localhost -U postgres -d taxi_db"
echo ""
