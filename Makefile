.PHONY: help setup reset install lint format typecheck test clean

PYTHON ?= python3
PIP ?= pip

help:
	@echo "Scientific Knowledge Lake — Common Commands"
	@echo "  make setup      Install Cloud/Kubernetes CLIs (default: GCP) and bootstrap .venv"
	@echo "  make reset      Remove .venv and local Python/build caches"
	@echo "  make install    Install package with dev and experiment dependencies"
	@echo "  make lint       Run ruff linter"
	@echo "  make format     Format source code with ruff"
	@echo "  make typecheck  Run mypy static type checks"
	@echo "  make test       Run unit test suite"
	@echo "  make smoke      Run local Spark and Iceberg integration tests"
	@echo "  make lab        Deploy and verify the synthetic lab"
	@echo "  make lab-status Show lab jobs, services, and verification evidence"
	@echo "  make lab-stop   Stop the lab and keep its data volumes"
	@echo "  make cloud-push   Push images via provider plugin (CLOUD=gcp|aws, default: gcp)"
	@echo "  make cloud-up     Provision Kubernetes cluster via provider plugin (CLOUD=gcp|aws)"
	@echo "  make cloud-check  Verify pushed images, Ready nodes (>=3), and default StorageClass"
	@echo "  make cloud-deploy Deploy SKL platform to the active cluster (cloud-agnostic)"
	@echo "  make cloud-pause  Scale worker nodes to 0 while preserving MinIO/Postgres PVCs"
	@echo "  make cloud-resume Scale worker nodes back up and wait for workloads Ready"
	@echo "  make cloud-status Show active kubectl context, nodes, pods, and PVCs"
	@echo "  make cloud-down   Tear down namespace/disks and delete cluster (CLOUD=gcp|aws)"
	@echo "  make clean        Remove caches and build artifacts"

setup:
	bash scripts/dev/setup.sh

reset:
	bash scripts/dev/reset.sh

install:
	$(PIP) install -e ".[dev,experiments,cluster]"

lint:
	ruff check src tests experiments scripts infra/images

format:
	ruff format src tests experiments scripts infra/images

typecheck:
	mypy src

test:
	pytest tests/unit

clean:
	rm -rf build dist *.egg-info .pytest_cache .mypy_cache .ruff_cache

.PHONY: smoke images push-images render-k8s

IMAGE_PREFIX ?= skl
IMAGE_TAG ?= dev

smoke:
	bash scripts/dev/smoke.sh

images:
	docker build -f infra/images/minio.Dockerfile -t $(IMAGE_PREFIX)/minio:$(IMAGE_TAG) .
	docker build -f infra/images/spark.Dockerfile -t $(IMAGE_PREFIX)/spark:$(IMAGE_TAG) .
	docker build -f infra/images/superset.Dockerfile -t $(IMAGE_PREFIX)/superset:$(IMAGE_TAG) .

push-images:
	docker push $(IMAGE_PREFIX)/minio:$(IMAGE_TAG)
	docker push $(IMAGE_PREFIX)/spark:$(IMAGE_TAG)
	docker push $(IMAGE_PREFIX)/superset:$(IMAGE_TAG)

render-k8s:
	kubectl kustomize infra/k8s

.PHONY: lab lab-status lab-stop

lab:
	bash scripts/lab/lab.sh up

lab-status:
	bash scripts/lab/lab.sh status

lab-stop:
	bash scripts/lab/lab.sh stop

CLOUD ?= gcp

.PHONY: cloud-push cloud-up cloud-check cloud-deploy cloud-pause cloud-resume cloud-status cloud-down

cloud-push:
	bash scripts/cloud.sh --provider $(CLOUD) push

cloud-up:
	bash scripts/cloud.sh --provider $(CLOUD) up

cloud-check:
	bash scripts/cloud.sh --provider $(CLOUD) check

cloud-deploy:
	bash scripts/cloud.sh --provider $(CLOUD) deploy

cloud-pause:
	bash scripts/cloud.sh --provider $(CLOUD) pause

cloud-resume:
	bash scripts/cloud.sh --provider $(CLOUD) resume

cloud-status:
	bash scripts/cloud.sh --provider $(CLOUD) status

cloud-down:
	bash scripts/cloud.sh --provider $(CLOUD) down
