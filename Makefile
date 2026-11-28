.PHONY: install lint seed test unit integration e2e

install:            ## dev environment (needs Java 17+ for Spark)
	pip install -e ".[dev]"

lint:               ## static checks
	ruff check .
	python tools/generate_seed.py --check

seed:               ## regenerate sql/control/04_seed_metadata.sql from /metadata
	python tools/generate_seed.py

unit:               ## fast tests: framework, DQ, loaders, metadata, ADF static validation
	pytest tests/unit

integration:        ## full scenario: Postgres + Spark + Delta, 7 pipeline runs (~2 min)
	pytest tests/integration

test: lint unit integration

e2e:                ## run the scenario and print the run reports
	python local/run_e2e.py --keep
