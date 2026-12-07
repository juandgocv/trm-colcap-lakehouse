.PHONY: install lint format test e2e wheel clean

PY ?= python

install:
	$(PY) -m pip install -r requirements-dev.txt
	$(PY) -m pip install -e . --no-deps

lint:
	ruff check .

format:
	ruff check --fix .
	ruff format .

test:
	$(PY) -m pytest

# Full local run on synthetic fixtures: ingest -> bronze -> silver -> DQ -> gold -> DQ
e2e:
	$(PY) -m lakehouse.cli run-local --local-dir /tmp/lakehouse_e2e --offline-fixtures

wheel:
	$(PY) -m build --wheel

clean:
	rm -rf build dist *.egg-info .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log
