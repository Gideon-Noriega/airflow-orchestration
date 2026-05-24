.PHONY: up down test test-dags test-operators lint trigger setup logs

up:
	docker compose up -d

down:
	docker compose down

test:
	pytest tests/ -v

test-dags:
	pytest tests/test_dag_integrity.py -v

test-operators:
	pytest tests/test_custom_operators.py -v

lint:
	ruff check dags/ plugins/ tests/
	mypy dags/ plugins/ --ignore-missing-imports

trigger:
	docker compose exec airflow-webserver airflow dags trigger 

setup:
	docker compose exec airflow-webserver airflow variables import configs/airflow_variables.json
	bash scripts/setup_connections.sh

logs:
	docker compose logs -f airflow-scheduler airflow-worker

clean:
	docker compose down -v
	rm -rf logs/
