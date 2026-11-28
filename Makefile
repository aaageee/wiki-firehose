PY ?= python
SPEED ?= 120
WINDOW ?= 60
SAMPLE ?= data/sample/firehose.ndjson.gz
LATE_EVERY ?= 0

.DEFAULT_GOAL := help

.PHONY: help install up down init produce produce-replay consume snapshot demo reset test test-kafka lint sample clean

help: ## Show the available commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

install: ## Create .venv and install the project (Python 3.10+)
	python3 -m venv .venv
	.venv/bin/python -m pip install -U pip
	.venv/bin/python -m pip install -r requirements.txt

up: ## Start the single-node Kafka broker (Docker)
	docker compose up -d

down: ## Stop the broker
	docker compose down

init: ## Create the wiki.edits topic with 3 partitions
	$(PY) -m firehose init

produce: ## Stream the live Wikimedia feed into Kafka
	$(PY) -m firehose produce live --seconds 300 --capture data/sample/live-capture.ndjson

produce-replay: ## Replay the committed sample at SPEED (event-time acceleration)
	$(PY) -m firehose produce replay --file $(SAMPLE) --speed $(SPEED)

consume: ## Consume, window, write Parquet and refresh the dashboard
	$(PY) -m firehose consume --window-seconds $(WINDOW) --snapshot-every 10

snapshot: ## Re-render the dashboard from the existing Parquet sink
	$(PY) -m firehose snapshot

demo: ## One-command replay demo (needs Kafka running)
	$(PY) -m firehose demo --speed $(SPEED) --window-seconds $(WINDOW) --inject-late-every $(LATE_EVERY)

sample: ## Re-slice a capture into the committed sample
	$(PY) scripts/make_sample.py --input $(INPUT) --seconds $(SAMPLE_SECONDS)

reset: ## Delete local sink/state (Kafka is untouched)
	$(PY) -m firehose reset

test: ## Unit tests (no Kafka needed)
	$(PY) -m pytest -m "not kafka"

test-kafka: ## End-to-end test against a real broker
	$(PY) -m pytest -m kafka

lint: ## Lint the Python code
	$(PY) -m ruff check .

clean: ## Remove generated artefacts and virtualenv
	rm -rf .venv build .pytest_cache .ruff_cache data/sink data/state data/sample/live-capture.ndjson dashboard/index.html dashboard/data.json
