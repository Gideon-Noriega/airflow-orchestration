"""Parameterized backfill DAG with date range handling and concurrency control."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="parameterized_backfill",
    default_args=default_args,
    description="Run targeted backfills with date range parameters",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["backfill", "manual", "utility"],
    max_active_runs=1,
    params={
        "start_date": Param(
            default="2024-01-01",
            type="string",
            description="Backfill start date (YYYY-MM-DD)",
        ),
        "end_date": Param(
            default="2024-01-31",
            type="string",
            description="Backfill end date (YYYY-MM-DD)",
        ),
        "target_table": Param(
            default="fact_transactions",
            type="string",
            enum=["fact_transactions", "dim_merchants", "mart_daily_revenue"],
            description="Table to backfill",
        ),
        "batch_size_days": Param(
            default=7,
            type="integer",
            minimum=1,
            maximum=30,
            description="Days per batch",
        ),
        "dry_run": Param(
            default=False,
            type="boolean",
            description="If true, log actions without executing",
        ),
    },
) as dag:

    @task()
    def validate_parameters(**context):
        params = context["params"]
        start = datetime.strptime(params["start_date"], "%Y-%m-%d")
        end = datetime.strptime(params["end_date"], "%Y-%m-%d")

        if end < start:
            raise ValueError(f"end_date ({end}) must be after start_date ({start})")
        if (end - start).days > 365:
            raise ValueError("Backfill range cannot exceed 365 days")

        total_days = (end - start).days + 1
        batch_size = params["batch_size_days"]
        num_batches = (total_days + batch_size - 1) // batch_size

        return {
            "start_date": params["start_date"],
            "end_date": params["end_date"],
            "target_table": params["target_table"],
            "batch_size_days": batch_size,
            "total_days": total_days,
            "num_batches": num_batches,
            "dry_run": params["dry_run"],
        }

    @task()
    def generate_batches(validation_result: dict):
        start = datetime.strptime(validation_result["start_date"], "%Y-%m-%d")
        end = datetime.strptime(validation_result["end_date"], "%Y-%m-%d")
        batch_size = validation_result["batch_size_days"]

        batches = []
        current = start
        batch_num = 0
        while current <= end:
            batch_end = min(current + timedelta(days=batch_size - 1), end)
            batches.append({
                "batch_id": batch_num,
                "batch_start": current.strftime("%Y-%m-%d"),
                "batch_end": batch_end.strftime("%Y-%m-%d"),
                "table": validation_result["target_table"],
                "dry_run": validation_result["dry_run"],
            })
            current = batch_end + timedelta(days=1)
            batch_num += 1

        print(f"Generated {len(batches)} batches for backfill")
        return batches

    @task()
    def process_batch(batch: dict):
        if batch["dry_run"]:
            print(f"[DRY RUN] Would process {batch['table']} "
                  f"from {batch['batch_start']} to {batch['batch_end']}")
            return {"batch_id": batch["batch_id"], "status": "dry_run", "rows": 0}

        print(f"Processing batch {batch['batch_id']}: {batch['table']} "
              f"[{batch['batch_start']} -> {batch['batch_end']}]")
        import random
        rows = random.randint(10000, 500000)
        return {"batch_id": batch["batch_id"], "status": "completed", "rows": rows}

    @task()
    def summarize_backfill(results: list):
        total_rows = sum(r["rows"] for r in results)
        completed = [r for r in results if r["status"] == "completed"]
        dry_runs = [r for r in results if r["status"] == "dry_run"]

        summary = {
            "total_batches": len(results),
            "completed": len(completed),
            "dry_runs": len(dry_runs),
            "total_rows_processed": total_rows,
        }
        print(f"Backfill complete: {summary}")
        return summary

    validated = validate_parameters()
    batches = generate_batches(validated)
    results = process_batch.expand(batch=batches)
    summarize_backfill(results)
