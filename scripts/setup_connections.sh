#!/bin/bash
set -euo pipefail

echo "Setting up Airflow connections..."

docker compose exec airflow-webserver airflow connections add 'postgres_warehouse' \
    --conn-type postgres \
    --conn-host warehouse-db \
    --conn-schema warehouse \
    --conn-login warehouse_user \
    --conn-password warehouse_pass \
    --conn-port 5432

docker compose exec airflow-webserver airflow connections add 'payments_api' \
    --conn-type http \
    --conn-host api.payments.internal \
    --conn-schema https \
    --conn-extra '{"token": "your-api-token"}'

docker compose exec airflow-webserver airflow connections add 'aws_default' \
    --conn-type aws \
    --conn-extra '{"region_name": "us-east-1"}'

echo "Connections configured successfully."
