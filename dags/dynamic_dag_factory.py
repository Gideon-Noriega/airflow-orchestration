"""Config-driven dynamic DAG generation from YAML definitions."""
import yaml
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.decorators import task
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.sensors.external_task import ExternalTaskSensor

CONFIGS_PATH = Path("/opt/airflow/include/configs")


def load_pipeline_configs():
    config_file = CONFIGS_PATH / "pipeline_config.yaml"
    if not config_file.exists():
        return []
    with open(config_file) as f:
        config = yaml.safe_load(f)
    return config.get("pipelines", [])


def create_extract_task(source_config: dict):
    def _extract(**context):
        source_type = source_config["type"]
        connection_id = source_config["connection_id"]
        print(f"Extracting from {source_type} via connection {connection_id}")
        return {"source": source_config["name"], "status": "extracted"}
    return _extract


def create_transform_task(transform_config: dict):
    def _transform(**context):
        ti = context["ti"]
        upstream_data = ti.xcom_pull(task_ids=f"extract_{transform_config['source']}")
        print(f"Transforming: {transform_config['logic']}")
        return {"source": upstream_data["source"], "status": "transformed"}
    return _transform


def create_load_task(target_config: dict):
    def _load(**context):
        ti = context["ti"]
        print(f"Loading to {target_config['table']} in {target_config['schema']}")
        return {"table": target_config["table"], "status": "loaded"}
    return _load


def generate_dag(pipeline_config: dict) -> DAG:
    dag_id = f"dynamic_{pipeline_config['name']}"
    schedule = pipeline_config.get("schedule", "@daily")
    owner = pipeline_config.get("owner", "data-engineering")

    default_args = {
        "owner": owner,
        "depends_on_past": pipeline_config.get("depends_on_past", False),
        "retries": pipeline_config.get("retries", 2),
        "retry_delay": timedelta(minutes=pipeline_config.get("retry_delay_minutes", 5)),
        "email_on_failure": True,
        "email": pipeline_config.get("alert_emails", []),
    }

    dag = DAG(
        dag_id=dag_id,
        default_args=default_args,
        description=pipeline_config.get("description", f"Auto-generated: {dag_id}"),
        schedule=schedule,
        start_date=datetime(2024, 1, 1),
        catchup=pipeline_config.get("catchup", False),
        tags=pipeline_config.get("tags", ["dynamic", "auto-generated"]),
        max_active_runs=pipeline_config.get("max_active_runs", 1),
    )

    with dag:
        extract_tasks = []
        for source in pipeline_config.get("sources", []):
            extract_op = PythonOperator(
                task_id=f"extract_{source['name']}",
                python_callable=create_extract_task(source),
            )
            extract_tasks.append(extract_op)

        transform_tasks = []
        for transform in pipeline_config.get("transforms", []):
            transform_op = PythonOperator(
                task_id=f"transform_{transform['name']}",
                python_callable=create_transform_task(transform),
            )
            for ext in extract_tasks:
                ext >> transform_op
            transform_tasks.append(transform_op)

        for target in pipeline_config.get("targets", []):
            load_op = PythonOperator(
                task_id=f"load_{target['table']}",
                python_callable=create_load_task(target),
            )
            for tr in transform_tasks:
                tr >> load_op

    return dag


for config in load_pipeline_configs():
    dag_obj = generate_dag(config)
    globals()[dag_obj.dag_id] = dag_obj
