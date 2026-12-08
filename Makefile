# Lakehouse Cost Lab — plain path without Airflow.
#   make setup            create .venv with Spark extras (needs Python 3.10-3.12 + Java 17)
#   make bench            full run (25M rows, ~5 GB raw CSV) -> results/
#   make bench ROWS=2000000 REPEATS=3   smaller run
#   make test | make api | make web
ROWS ?= 25000000
REPEATS ?= 5
PY ?= .venv/bin/python
UV ?= uv

# Homebrew's openjdk@17 is keg-only; pick it up if JAVA_HOME is not set.
ifeq ($(JAVA_HOME),)
  ifneq ($(wildcard /opt/homebrew/opt/openjdk@17),)
    export JAVA_HOME := /opt/homebrew/opt/openjdk@17
    export PATH := $(JAVA_HOME)/bin:$(PATH)
  endif
endif

.PHONY: setup generate ingest compact benchmark report bench test test-spark api web clean

setup:
	$(UV) venv --python 3.12 .venv
	$(UV) pip install --python $(PY) -e '.[spark,api,dev]'

generate:
	$(PY) -m lcl.cli generate --rows $(ROWS)

ingest:
	$(PY) -m lcl.cli ingest

compact:
	$(PY) -m lcl.cli compact

benchmark:
	$(PY) -m lcl.cli bench --repeats $(REPEATS)

report:
	$(PY) -m lcl.cli report

bench: generate ingest compact benchmark report

test:
	$(PY) -m pytest -q -m "not spark"

test-spark:
	$(PY) -m pytest -q

api:
	$(PY) -m uvicorn api.main:app --reload --port 8000

web:
	cd web && npm ci && npm run build

clean:
	rm -rf data
