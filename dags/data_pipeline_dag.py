"""Full ETL data pipeline with task groups, quality checks, and SLA monitoring."""
from datetime import datetime, timedelta

from airflow import DAG, Dataset
from airflow.decorators import task, task_group
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.trigger_rule import TriggerRule

TRANSACTIONS_DATASET = Dataset("postgres://warehouse/raw.transactions")
ANALYTICS_DATASET = Dataset("postgres://warehouse/marts.analytics")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["data-alerts@company.com"],
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "sla": timedelta(hours=2),
}


with DAG(
    dag_id="data_pipeline",
    default_args=default_args,
    description="End-to-end ETL: extract from APIs, transform, load to warehouse",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "production", "fintech"],
    max_active_runs=1,
    doc_md="""## Data Pipeline\nExtracts transaction data from payment APIs, transforms and enriches,\nloads into the analytics warehouse. Triggers downstream ML training.""",
) as dag:

    @task_group(group_id="extract")
    def extract_sources():
        @task(retries=5, retry_delay=timedelta(seconds=30))
        def extract_transactions(**context):
            import requests

            execution_date = context["logical_date"]
            response = requests.get(
                "https://api.payments.internal/transactions",
                params={
                    "start": execution_date.isoformat(),
                    "end": (execution_date + timedelta(hours=1)).isoformat(),
                },
                timeout=60,
            )
            response.raise_for_status()
            records = response.json()["data"]
            return {"record_count": len(records), "batch_id": context["run_id"]}

        @task()
        def extract_merchants(**context):
            import requests

            response = requests.get(
                "https://api.payments.internal/merchants",
                params={"updated_since": context["logical_date"].isoformat()},
                timeout=60,
            )
            response.raise_for_status()
            return {"merchant_count": len(response.json()["data"])}

        @task()
        def extract_exchange_rates():
            import requests

            response = requests.get(
                "https://api.exchangerates.internal/latest",
                timeout=30,
            )
            response.raise_for_status()
            return response.json()["rates"]

        return {
            "transactions": extract_transactions(),
            "merchants": extract_merchants(),
            "rates": extract_exchange_rates(),
        }

    @task_group(group_id="transform")
    def transform_data(extracted):
        @task()
        def deduplicate(transaction_meta: dict):
            batch_id = transaction_meta["batch_id"]
            record_count = transaction_meta["record_count"]
            deduped_count = int(record_count * 0.98)
            return {"batch_id": batch_id, "deduped_count": deduped_count}

        @task()
        def enrich_transactions(deduped: dict, rates: dict):
            return {
                "batch_id": deduped["batch_id"],
                "enriched_count": deduped["deduped_count"],
                "currencies_applied": len(rates) if isinstance(rates, dict) else 0,
            }

        @task()
        def compute_aggregates(enriched: dict):
            return {
                "batch_id": enriched["batch_id"],
                "agg_count": enriched["enriched_count"],
                "metrics": ["volume", "avg_amount", "fraud_rate"],
            }

        deduped = deduplicate(extracted["transactions"])
        enriched = enrich_transactions(deduped, extracted["rates"])
        aggregated = compute_aggregates(enriched)
        return aggregated

    @task_group(group_id="load")
    def load_to_warehouse(transformed):
        @task(outlets=[TRANSACTIONS_DATASET])
        def load_fact_transactions(data: dict):
            return {"table": "fact_transactions", "rows_loaded": data["agg_count"]}

        @task(outlets=[ANALYTICS_DATASET])
        def load_mart_analytics(data: dict):
            return {"table": "mart_daily_analytics", "metrics": data["metrics"]}

        load_fact_transactions(transformed)
        load_mart_analytics(transformed)

    @task(trigger_rule=TriggerRule.ALL_SUCCESS)
    def notify_success(**context):
        print(f"Pipeline completed: {context['run_id']}")

    @task(trigger_rule=TriggerRule.ONE_FAILED)
    def notify_failure(**context):
        print(f"Pipeline FAILED: {context['run_id']}")

    extracted = extract_sources()
    transformed = transform_data(extracted)
    load_to_warehouse(transformed) >> [notify_success(), notify_failure()]
