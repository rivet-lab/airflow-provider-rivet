# Mutation testing of airflow_provider_rivet/ (docs/development.md, "Mutation testing"), in a Linux container (dev/mutants.sh).
# RIVET_SRC: a rivet checkout at RIVET_CONTRACT_REF, as for `pytest` (default ../rivet).

.PHONY: mutants mutants-results mutants-clean dev dev-up dev-status dev-down

mutants:  ## run every mutant (resumes: finished mutants keep their result in mutants/), then list the survivors
	dev/mutants.sh
	dev/mutants.sh mutmut results

mutants-results:  ## the survivors, timeouts and other non-killed mutants of the last run
	dev/mutants.sh mutmut results

mutants-clean:  ## forget every result: the next `make mutants` starts over
	rm -rf mutants

# The dev stand and the smoke in one command (docs/development.md, "One command: make dev").
# ENGINES: comma list of postgres,mysql,mssql,oracle,mongo (default postgres). CLICKHOUSE=1: also MinIO + ClickHouse.
# ONE_BY_ONE=1: each engine alone (start, smoke, remove); chosen by itself when memory cannot hold them all.
# SHARED=1: use the stand already running on the default ports instead of an isolated copy.
DEV_FLAGS = --engines $(or $(ENGINES),postgres) $(if $(CLICKHOUSE),--clickhouse) $(if $(SHARED),--shared-stand) $(if $(ONE_BY_ONE),--one-by-one)

dev:  ## start the stand services that are not running, then run the smoke (batch + CDC) on them
	python3 dev/dev_stack.py run $(DEV_FLAGS)

dev-up:  ## only start the stand services, no smoke
	python3 dev/dev_stack.py up $(DEV_FLAGS)

dev-status:  ## what `make dev` would reuse, start or refuse, without starting anything
	python3 dev/dev_stack.py status $(DEV_FLAGS)

dev-down:  ## remove only the containers, volumes and networks `make dev` started (project rivet-provider-dev)
	python3 dev/dev_stack.py down
