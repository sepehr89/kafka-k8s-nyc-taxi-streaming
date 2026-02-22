#!/bin/bash

# deploy_infra.sh - Deploy infrastructure (Kafka, Postgres) via Docker Compose
# This script starts Kafka + Postgres using Docker Compose for a local dev experience.
# Kubernetes apps (in kind) connect to these services via host.docker.internal.

set -e

NAMESPACE="taxi-streaming"

echo "====================================="
echo "Deploying infrastructure"
echo "====================================="

# Check prerequisites
if ! command -v kubectl &> /dev/null; then
    echo "ERROR: kubectl is not installed."
    exit 1
fi

if ! command -v docker &> /dev/null; then
    echo "ERROR: docker is not installed."
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo "ERROR: docker-compose is not installed."
    exit 1
fi

# Create namespace
echo "Creating namespace '$NAMESPACE'..."
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

# Start Docker Compose stack (Kafka + Zookeeper + Postgres)
echo "Starting Docker Compose stack (Kafka + Postgres) on host..."
docker compose -f infra/docker-compose.kafka-postgres.yml up -d
echo "✓ Docker Compose stack started"

# Wait a bit for services to be healthy
sleep 3

# Create/patch ConfigMap so apps in kind cluster can reach host.docker.internal
echo "Creating/patching taxi-config ConfigMap..."
kubectl create configmap taxi-config \
  --from-literal=KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092 \
  --from-literal=TOPIC_TRIPS_RAW=trips_raw \
  --from-literal=EVENTS_PER_SEC=2 \
  --from-literal=CSV_PATH=/mnt/data/nyc_taxi_sample.csv \
  --from-literal=CONSUMER_GROUP=taxi-processor \
  --from-literal=POSTGRES_HOST=host.docker.internal \
  --from-literal=POSTGRES_PORT=55432 \
  --from-literal=POSTGRES_DB=taxi_db \
  --from-literal=POSTGRES_USER=postgres \
  -n "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

echo "✓ ConfigMap created/patched"

echo ""
echo "✓ Infrastructure deployed successfully"
echo ""
echo "Services are running via Docker Compose:"
echo "  • Kafka:     host.docker.internal:9092"
echo "  • Zookeeper: host.docker.internal:2181"
echo "  • Postgres:  host.docker.internal:55432"
echo ""
echo "To check Docker Compose status:"
echo "  docker compose -f infra/docker-compose.kafka-postgres.yml ps"
echo ""
echo "To view logs:"
echo "  docker compose -f infra/docker-compose.kafka-postgres.yml logs kafka"
echo "  docker compose -f infra/docker-compose.kafka-postgres.yml logs postgres"
echo ""
