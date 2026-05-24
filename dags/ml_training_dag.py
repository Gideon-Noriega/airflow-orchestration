"""ML training pipeline with branching, model evaluation, and conditional deployment."""
from datetime import datetime, timedelta

from airflow import DAG, Dataset
from airflow.decorators import task, task_group
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

ANALYTICS_DATASET = Dataset("postgres://warehouse/marts.analytics")
MODEL_DATASET = Dataset("s3://models/fraud_detector/latest")

default_args = {
    "owner": "ml-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="ml_training_pipeline",
    default_args=default_args,
    description="Train, evaluate, and conditionally deploy fraud detection model",
    schedule=[ANALYTICS_DATASET],
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ml", "training", "fraud-detection"],
    max_active_runs=1,
) as dag:

    @task()
    def prepare_training_data(**context):
        return {
            "train_path": "s3://data/train/fraud_2024.parquet",
            "test_path": "s3://data/test/fraud_2024.parquet",
            "feature_count": 47,
            "train_samples": 1_250_000,
            "test_samples": 312_500,
            "fraud_ratio": 0.023,
        }

    @task_group(group_id="training")
    def train_models(data_meta: dict):
        @task()
        def train_xgboost(meta: dict):
            return {
                "model_type": "xgboost",
                "auc_roc": 0.964,
                "precision": 0.891,
                "recall": 0.834,
                "f1": 0.861,
                "artifact_path": "s3://models/fraud_xgb_v12.pkl",
            }

        @task()
        def train_lightgbm(meta: dict):
            return {
                "model_type": "lightgbm",
                "auc_roc": 0.958,
                "precision": 0.877,
                "recall": 0.849,
                "f1": 0.863,
                "artifact_path": "s3://models/fraud_lgbm_v12.pkl",
            }

        @task()
        def train_neural_net(meta: dict):
            return {
                "model_type": "neural_net",
                "auc_roc": 0.971,
                "precision": 0.902,
                "recall": 0.821,
                "f1": 0.860,
                "artifact_path": "s3://models/fraud_nn_v12.pkl",
            }

        return {
            "xgb": train_xgboost(data_meta),
            "lgbm": train_lightgbm(data_meta),
            "nn": train_neural_net(data_meta),
        }

    @task()
    def select_champion(models: dict):
        champion = max(models.values(), key=lambda m: m["f1"])
        current_prod_f1 = 0.845
        improvement = champion["f1"] - current_prod_f1
        return {
            "champion": champion,
            "current_prod_f1": current_prod_f1,
            "improvement": improvement,
            "should_deploy": improvement > 0.005,
        }

    def decide_deployment(**context):
        ti = context["ti"]
        result = ti.xcom_pull(task_ids="select_champion")
        if result["should_deploy"]:
            return "deploy_model"
        return "skip_deployment"

    branch = BranchPythonOperator(
        task_id="deployment_decision",
        python_callable=decide_deployment,
    )

    @task(outlets=[MODEL_DATASET])
    def deploy_model(**context):
        ti = context["ti"]
        result = ti.xcom_pull(task_ids="select_champion")
        champion = result["champion"]
        return {
            "deployed_model": champion["model_type"],
            "version": "v12",
            "endpoint": "fraud-detector-prod",
        }

    skip = EmptyOperator(task_id="skip_deployment")

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def log_experiment(**context):
        ti = context["ti"]
        result = ti.xcom_pull(task_ids="select_champion")
        print(f"Experiment logged: champion={result['champion']['model_type']}, "
              f"deployed={result['should_deploy']}")

    data_meta = prepare_training_data()
    models = train_models(data_meta)
    champion = select_champion(models)
    champion >> branch >> [deploy_model(), skip]
    [deploy_model(), skip] >> log_experiment()
