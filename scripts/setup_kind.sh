#!/bin/bash

# setup_kind.sh - Create a local Kubernetes cluster using kind
# This script creates a kind cluster with Kafka and Postgres services exposed.

set -e

CLUSTER_NAME="${CLUSTER_NAME:-taxi-streaming}"
KIND_REGISTRY_PORT="${KIND_REGISTRY_PORT:-5000}"

echo "====================================="
echo "Setting up kind cluster: $CLUSTER_NAME"
echo "====================================="

# Check if kind is installed
if ! command -v kind &> /dev/null; then
    echo "ERROR: kind is not installed. Install from https://kind.sigs.k8s.io/"
    exit 1
fi

# Check if kubectl is installed
if ! command -v kubectl &> /dev/null; then
    echo "ERROR: kubectl is not installed. Install from https://kubernetes.io/docs/tasks/tools/"
    exit 1
fi

# Create kind cluster config
KIND_CONFIG=$(mktemp)
cat > "$KIND_CONFIG" << 'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
name: taxi-streaming
nodes:
- role: control-plane
- role: worker
EOF

# Check if cluster already exists
if kind get clusters | grep -q "^$CLUSTER_NAME\$"; then
    echo "Kind cluster '$CLUSTER_NAME' already exists."
    echo "To recreate, run: kind delete cluster --name $CLUSTER_NAME"
else
    echo "Creating kind cluster..."
    kind create cluster --config "$KIND_CONFIG"
fi

rm "$KIND_CONFIG"

# Set the context
kubectl cluster-info
kubectl config use-context "kind-$CLUSTER_NAME"

echo ""
echo "✓ Kind cluster '$CLUSTER_NAME' is ready"
echo "  Use 'kubectl config use-context kind-$CLUSTER_NAME' to switch contexts"
echo ""
