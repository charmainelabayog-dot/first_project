PYTHON ?= python3

.PHONY: help dev test stress lint fmt typecheck check bench serve clean

help:
	@echo "make dev        install in editable mode with dev tools"
	@echo "make test       run the test suite"
	@echo "make stress     run the randomized model test over 200 seeds"
	@echo "make check      lint, format check, type check and tests (what CI runs)"
	@echo "make bench      run the db_bench-style benchmark"
	@echo "make serve      start the Redis-compatible server on :6380"

dev:
	$(PYTHON) -m pip install -e '.[dev]'

test:
	$(PYTHON) -m pytest

stress:
	STRATA_SEEDS=200 STRATA_OPS=5000 $(PYTHON) -m pytest tests/test_model.py -q

lint:
	ruff check src tests
	ruff format --check src tests

fmt:
	ruff check --fix src tests
	ruff format src tests

typecheck:
	mypy

check: lint typecheck test

bench:
	PYTHONPATH=src $(PYTHON) -m strata bench --num 200000

serve:
	PYTHONPATH=src $(PYTHON) -m strata serve --dir strata-data

clean:
	rm -rf build dist *.egg-info .pytest_cache .mypy_cache .ruff_cache strata-data
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
