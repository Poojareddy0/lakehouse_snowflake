.PHONY: help setup infra-plan infra-apply ingest glue-bronze glue-gold dbt-run dbt-test costs lint test

help:
	@echo "lakehouse-pipeline — available commands"
	@echo ""
	@echo "  setup          Install Python dependencies"
	@echo "  infra-plan     Terraform plan"
	@echo "  infra-apply    Terraform apply"
	@echo "  ingest         Run Bronze ingestion for today"
	@echo "  glue-bronze    Submit Glue bronze→silver job"
	@echo "  glue-gold      Submit Glue silver→gold job"
	@echo "  dbt-run        Run all dbt models"
	@echo "  dbt-test       Run all dbt tests"
	@echo "  costs          Run FinOps cost tracker"
	@echo "  lint           Ruff + mypy"
	@echo "  test           pytest"

setup:
	pip install -r requirements.txt
	cd dbt_project && dbt deps

infra-plan:
	cd infra && terraform init && terraform plan

infra-apply:
	cd infra && terraform apply

ingest:
	python ingestion/ingest_bronze.py --date $(shell date +%Y-%m-%d)

dbt-run:
	cd dbt_project && dbt run --target dev --select staging+

dbt-test:
	cd dbt_project && dbt test --target dev --select staging+ --store-failures

costs:
	python finops/cost_tracker.py --date $(shell date -d yesterday +%Y-%m-%d)

lint:
	ruff check ingestion/ glue_jobs/ finops/ airflow/
	mypy ingestion/ finops/ --ignore-missing-imports

test:
	pytest tests/ -v --tb=short
