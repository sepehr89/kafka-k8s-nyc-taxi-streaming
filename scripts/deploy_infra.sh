#!/bin/bash

# deploy_infra.sh - Deploy infrastructure (Kafka, Postgres) via Helm
# This script installs Kafka and Postgres using Helm charts into the kind cluster.

set -e

NAMESPACE="taxi-streaming"

echo "====================================="
echo "Deploying infrastructure to Kubernetes"
echo "====================================="

# Check if helm is installed
if ! command -v helm &> /dev/null; then
    echo "ERROR: helm is not installed. Install from https://helm.sh/"
    exit 1
fi

# Create namespace
echo "Creating namespace '$NAMESPACE'..."
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

# Add Bitnami Helm repository
echo "Adding Bitnami Helm repository..."
helm repo add bitnami https://charts.bitnami.com/bitnami --force-update

# Install Kafka using Helm
echo "Installing Kafka..."
helm upgrade --install kafka bitnami/kafka \
  --namespace "$NAMESPACE" \
  --set "persistence.enabled=false" \
  --set "controller.replicaCount=1" \
  --set "broker.replicaCount=1" \
  --wait \
  --timeout 5m

# Install PostgreSQL using Helm
echo "Installing PostgreSQL..."
helm upgrade --install postgres bitnami/postgresql \
  --namespace "$NAMESPACE" \
  --set "auth.postgresPassword=placeholder-password-change-me" \
  --set "primary.persistence.enabled=false" \
  --set "primary.initdb.scripts.init\.sql=CREATE DATABASE taxi_db;" \
  --wait \
  --timeout 5m

echo ""
echo "✓ Infrastructure deployed successfully"
echo ""
echo "To check status:"
echo "  kubectl get pods -n $NAMESPACE"
echo ""
echo "To access Kafka:"
echo "  kubectl port-forward -n $NAMESPACE svc/kafka 9092:9092"
echo ""
echo "To access Postgres:"
echo "  kubectl port-forward -n $NAMESPACE svc/postgres-postgresql 5432:5432"
echo ""
