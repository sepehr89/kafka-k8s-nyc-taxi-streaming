#!/bin/bash

# deploy_apps.sh - Build Docker images and deploy producer/processor apps
# This script builds Docker images, loads them into kind, and applies K8s manifests.

set -e

NAMESPACE="taxi-streaming"
PRODUCER_IMAGE="producer:latest"
PROCESSOR_IMAGE="processor:latest"

echo "====================================="
echo "Building and deploying applications"
echo "====================================="

# Function to build and load Docker image into kind
build_and_load_image() {
    local image_name=$1
    local dockerfile_dir=$2
    
    echo "Building Docker image: $image_name from $dockerfile_dir"
    docker build -t "$image_name" "$dockerfile_dir"
    
    echo "Loading image into kind cluster..."
    kind load docker-image "$image_name"
}

# Build and load producer image
build_and_load_image "$PRODUCER_IMAGE" "./producer"

# Build and load processor image
build_and_load_image "$PROCESSOR_IMAGE" "./processor"

# Create ConfigMap for sample data if it exists
if [ -f "sample_data/nyc_taxi_sample.csv" ]; then
    echo "Creating ConfigMap for sample data..."
    kubectl create configmap sample-data \
        --from-file=sample_data/nyc_taxi_sample.csv \
        -n "$NAMESPACE" \
        --dry-run=client -o yaml | kubectl apply -f -
else
    echo "WARNING: sample_data/nyc_taxi_sample.csv not found. Producer will use synthetic data."
    # Create empty ConfigMap as placeholder
    kubectl create configmap sample-data \
        -n "$NAMESPACE" \
        --dry-run=client -o yaml | kubectl apply -f -
fi

# Apply infrastructure manifests
echo "Applying K8s manifests..."
kubectl apply -f infra/k8s/namespace.yaml
kubectl apply -f infra/k8s/configmap.yaml
kubectl apply -f infra/k8s/secret.yaml

# Apply application manifests
kubectl apply -f infra/k8s/producer-deployment.yaml
kubectl apply -f infra/k8s/producer-service.yaml
kubectl apply -f infra/k8s/processor-deployment.yaml
kubectl apply -f infra/k8s/processor-service.yaml

echo ""
echo "✓ Applications deployed successfully"
echo ""
echo "Waiting for pods to be ready..."
# Wait for producer and processor pods separately to avoid shell parsing issues
kubectl wait --for=condition=ready pod -l app=producer -n "$NAMESPACE" --timeout=120s || true
kubectl wait --for=condition=ready pod -l app=processor -n "$NAMESPACE" --timeout=120s || true

echo ""
echo "Pod status:"
kubectl get pods -n "$NAMESPACE"
echo ""
echo "To view logs:"
echo "  kubectl logs -n $NAMESPACE -f deployment/producer"
echo "  kubectl logs -n $NAMESPACE -f deployment/processor"
echo ""
