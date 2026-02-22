#!/bin/bash

# teardown.sh - Clean up the Kubernetes resources and kind cluster
# This script removes all deployed resources and optionally deletes the kind cluster.

set -e

NAMESPACE="taxi-streaming"
CLUSTER_NAME="${CLUSTER_NAME:-taxi-streaming}"

echo "====================================="
echo "Tearing down deployment"
echo "====================================="

# Remove application resources
echo "Removing application deployments..."
kubectl delete deployment,service -n "$NAMESPACE" --all || true

# Remove infrastructure
echo "Removing infrastructure (Kafka, Postgres)..."
helm uninstall kafka -n "$NAMESPACE" || true
helm uninstall postgres -n "$NAMESPACE" || true

# Remove namespace
echo "Removing namespace..."
kubectl delete namespace "$NAMESPACE" --ignore-not-found || true

# Optionally delete the kind cluster
echo ""
read -p "Do you want to delete the kind cluster '$CLUSTER_NAME'? (y/n) " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "Deleting kind cluster..."
    kind delete cluster --name "$CLUSTER_NAME"
    echo "✓ Kind cluster deleted"
else
    echo "Kind cluster '$CLUSTER_NAME' is still running."
    echo "To delete later, run: kind delete cluster --name $CLUSTER_NAME"
fi

echo ""
echo "✓ Teardown completed"
echo ""
