"""Data quality validation DAG with custom sensors and alerting."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.operators.python import BranchPythonOperator, ShortCircuitOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "data-quality",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

QUALITY_THRESHOLDS = {
    "null_rate_max": 0.05,
    "duplicate_rate_max": 0.01,
    "freshness_max_hours": 3,
    "schema_match": True,
    "row_count_min": 1000,
    "value_range_check": True,
}

with DAG(
    dag_id="data_quality_checks",
    default_args=default_args,
    description="Validate data quality across warehouse tables",
    schedule="0 */2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["quality", "monitoring", "alerting"],
    max_active_runs=1,
) as dag:

    @task()
    def get_tables_to_validate():
        return [
            {"schema": "raw", "table": "transactions", "priority": "critical"},
            {"schema": "raw", "table": "merchants", "priority": "high"},
            {"schema": "marts", "table": "daily_revenue", "priority": "critical"},
            {"schema": "marts", "table": "user_segments", "priority": "medium"},
        ]

    @task()
    def check_freshness(table_info: dict):
        import random
        hours_since_update = random.uniform(0.5, 4.0)
        passed = hours_since_update <= QUALITY_THRESHOLDS["freshness_max_hours"]
        return {
            "check": "freshness",
            "table": f"{table_info['schema']}.{table_info['table']}",
            "hours_since_update": round(hours_since_update, 2),
            "threshold": QUALITY_THRESHOLDS["freshness_max_hours"],
            "passed": passed,
        }

    @task()
    def check_nulls(table_info: dict):
        import random
        null_rate = random.uniform(0.0, 0.08)
        passed = null_rate <= QUALITY_THRESHOLDS["null_rate_max"]
        return {
            "check": "null_rate",
            "table": f"{table_info['schema']}.{table_info['table']}",
            "null_rate": round(null_rate, 4),
            "threshold": QUALITY_THRESHOLDS["null_rate_max"],
            "passed": passed,
        }

    @task()
    def check_duplicates(table_info: dict):
        import random
        dup_rate = random.uniform(0.0, 0.02)
        passed = dup_rate <= QUALITY_THRESHOLDS["duplicate_rate_max"]
        return {
            "check": "duplicate_rate",
            "table": f"{table_info['schema']}.{table_info['table']}",
            "duplicate_rate": round(dup_rate, 4),
            "threshold": QUALITY_THRESHOLDS["duplicate_rate_max"],
            "passed": passed,
        }

    @task()
    def check_row_count(table_info: dict):
        import random
        row_count = random.randint(500, 50000)
        passed = row_count >= QUALITY_THRESHOLDS["row_count_min"]
        return {
            "check": "row_count",
            "table": f"{table_info['schema']}.{table_info['table']}",
            "row_count": row_count,
            "threshold": QUALITY_THRESHOLDS["row_count_min"],
            "passed": passed,
        }

    @task()
    def aggregate_results(freshness, nulls, duplicates, row_count):
        all_checks = [freshness, nulls, duplicates, row_count]
        failures = [c for c in all_checks if not c["passed"]]
        return {
            "total_checks": len(all_checks),
            "passed": len(all_checks) - len(failures),
            "failed": len(failures),
            "failures": failures,
            "overall_passed": len(failures) == 0,
        }

    def decide_alert(**context):
        ti = context["ti"]
        results = ti.xcom_pull(task_ids="aggregate_results")
        if not results["overall_passed"]:
            return "send_alert"
        return "log_success"

    branch = BranchPythonOperator(
        task_id="alert_decision",
        python_callable=decide_alert,
    )

    @task()
    def send_alert(**context):
        ti = context["ti"]
        results = ti.xcom_pull(task_ids="aggregate_results")
        failures = results["failures"]
        print(f"ALERT: {len(failures)} quality checks failed!")
        for f in failures:
            print(f"  - {f['table']}: {f['check']} = {f.get('null_rate') or f.get('duplicate_rate') or f.get('row_count') or f.get('hours_since_update')}")

    @task()
    def log_success(**context):
        print("All quality checks passed.")

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def update_quality_dashboard(**context):
        ti = context["ti"]
        results = ti.xcom_pull(task_ids="aggregate_results")
        print(f"Dashboard updated: {results['passed']}/{results['total_checks']} checks passed")

    tables = get_tables_to_validate()

    freshness = check_freshness(tables[0])
    nulls = check_nulls(tables[0])
    duplicates = check_duplicates(tables[0])
    row_count = check_row_count(tables[0])

    results = aggregate_results(freshness, nulls, duplicates, row_count)
    results >> branch >> [send_alert(), log_success()]
    [send_alert(), log_success()] >> update_quality_dashboard()
