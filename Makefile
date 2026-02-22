.PHONY: help producer-test processor-test test build-producer build-processor build docker-build kind-setup deploy teardown logs logs-producer logs-processor clean

help:
	@echo "kafka-k8s-nyc-taxi-streaming - Makefile"
	@echo ""
	@echo "Targets:"
	@echo "  make test              - Run all unit tests (producer + processor)"
	@echo "  make producer-test     - Run producer unit tests"
	@echo "  make processor-test    - Run processor unit tests"
	@echo ""
	@echo "  make build-producer    - Build producer Docker image"
	@echo "  make build-processor   - Build processor Docker image"
	@echo "  make build             - Build both images"
	@echo ""
	@echo "  make kind-setup        - Create kind cluster"
	@echo "  make deploy-infra      - Deploy Kafka & Postgres via Helm"
	@echo "  make deploy-apps       - Deploy producer & processor apps"
	@echo "  make deploy            - Deploy infra + apps (full setup)"
	@echo ""
	@echo "  make smoke-test        - Run smoke tests"
	@echo "  make logs              - Tail all logs"
	@echo "  make logs-producer     - Tail producer logs"
	@echo "  make logs-processor    - Tail processor logs"
	@echo ""
	@echo "  make teardown          - Delete all deployments"
	@echo "  make clean             - Clean local build artifacts"

# Testing
test: producer-test processor-test

producer-test:
	@echo "Running producer tests..."
	cd producer && pipenv install && pipenv run python -m unittest discover tests

processor-test:
	@echo "Running processor tests..."
	cd processor && pipenv install && pipenv run python -m unittest discover tests

# Docker builds
build-producer:
	@echo "Building producer Docker image..."
	docker build -t producer:latest ./producer

build-processor:
	@echo "Building processor Docker image..."
	docker build -t processor:latest ./processor

build: build-producer build-processor

# Kubernetes
kind-setup:
	@echo "Setting up kind cluster..."
	./scripts/setup_kind.sh

deploy-infra:
	@echo "Deploying infrastructure (Kafka, Postgres)..."
	./scripts/deploy_infra.sh

deploy-apps: build
	@echo "Deploying applications..."
	./scripts/deploy_apps.sh

deploy: kind-setup deploy-infra deploy-apps
	@echo "Full deployment complete!"

smoke-test:
	@echo "Running smoke tests..."
	./scripts/smoke_test.sh

# Logging
logs:
	@kubectl logs -n taxi-streaming -f deployment/producer &
	@kubectl logs -n taxi-streaming -f deployment/processor &

logs-producer:
	@kubectl logs -n taxi-streaming -f deployment/producer

logs-processor:
	@kubectl logs -n taxi-streaming -f deployment/processor

# Cleanup
teardown:
	@echo "Tearing down deployment..."
	./scripts/teardown.sh

clean:
	@echo "Cleaning local artifacts..."
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	rm -rf producer/.eggs producer/dist producer/build producer/*.egg-info
	rm -rf processor/.eggs processor/dist processor/build processor/*.egg-info
	rm -rf .tmp *.log

# Quick demo
demo: deploy smoke-test logs

.DEFAULT_GOAL := help
