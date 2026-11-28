.PHONY: install lint seed test unit integration e2e bench

install:
	pip install -e ".[dev]"

lint:
	ruff check .
	python tools/generate_seed.py --check

seed:
	python tools/generate_seed.py

unit:
	pytest tests/unit

integration:
	pytest tests/integration

test: lint unit integration

e2e:
	python local/run_e2e.py --keep

bench:
	CARESYNC_DRIVER_MEMORY=4g python local/benchmark.py --sizes 100000,500000
