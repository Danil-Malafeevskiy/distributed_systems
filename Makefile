N ?= 200
PROFILE ?= quick
PYTHON ?= .venv/bin/python
export LAB_UID := $(shell id -u)
export LAB_GID := $(shell id -g)
export LAB_DOCKER_GID := $(shell stat -c '%g' /var/run/docker.sock)

.PHONY: setup up down test lint experiments browser-install test-ui

setup:
	python3 -m venv .venv
	.venv/bin/pip install -r requirements.lock -r requirements-dev.lock
	.venv/bin/pip install --no-deps -e .

up:
	docker compose up --build -d --scale node=$(N) --wait --wait-timeout 180
	docker compose exec -T controller python -m spreadlab.cli wait --url http://127.0.0.1:8000 --nodes $(N)

down:
	docker compose down

test:
	$(PYTHON) -m pytest -q

lint:
	.venv/bin/ruff check .

experiments:
	docker compose exec -T controller python -m spreadlab.cli experiments --url http://127.0.0.1:8000 --profile $(PROFILE) --nodes $(N) --output /results/exports

browser-install:
	$(PYTHON) -m playwright install chromium

test-ui:
	$(PYTHON) scripts/check_ui.py
