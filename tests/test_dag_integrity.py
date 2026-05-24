"""DAG integrity tests — catch import errors and structural issues."""
import pytest
from airflow.models import DagBag


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder="dags/", include_examples=False)


def test_no_import_errors(dagbag):
    assert len(dagbag.import_errors) == 0, f"Import errors: {dagbag.import_errors}"


def test_dags_loaded(dagbag):
    assert dagbag.size() > 0, "No DAGs found"


@pytest.mark.parametrize("dag_id", [
    "data_pipeline",
    "ml_training_pipeline",
    "data_quality_checks",
    "parameterized_backfill",
])
def test_dag_exists(dagbag, dag_id):
    assert dag_id in dagbag.dags, f"DAG {dag_id} not found"


@pytest.mark.parametrize("dag_id", [
    "data_pipeline",
    "ml_training_pipeline",
    "data_quality_checks",
    "parameterized_backfill",
])
def test_dag_has_no_cycles(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert not dag.test_cycle(), f"DAG {dag_id} has cycles"


@pytest.mark.parametrize("dag_id", [
    "data_pipeline",
    "ml_training_pipeline",
    "data_quality_checks",
])
def test_dag_has_owner(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    for task in dag.tasks:
        assert task.owner != "airflow", f"Task {task.task_id} uses default owner"


def test_dag_has_tags(dagbag):
    for dag_id, dag in dagbag.dags.items():
        assert dag.tags, f"DAG {dag_id} has no tags"


def test_dag_max_active_runs(dagbag):
    for dag_id, dag in dagbag.dags.items():
        assert dag.max_active_runs <= 3, (
            f"DAG {dag_id} has max_active_runs={dag.max_active_runs} (too high)"
        )
