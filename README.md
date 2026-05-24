# Airflow Orchestration

Production-grade Apache Airflow patterns for data platform orchestration, demonstrating dynamic DAGs, custom operators, sensors, and testing strategies.

## Architecture

```
                    +-------------------+
                    |   Pipeline Config |
                    |   (YAML/JSON)     |
                    +--------+----------+
                             |
                             v
              +------------------------------+
              |    Dynamic DAG Factory       |
              |  (config-driven generation)  |
              +------------------------------+
                             |
          +------------------+------------------+
          |                  |                  |
          v                  v                  v
+------------------+ +------------------+ +------------------+
| Data Pipeline    | | ML Training      | | Data Quality     |
| DAG              | | DAG              | | DAG              |
| - Extract (API)  | | - Feature eng    | | - Freshness      |
| - Transform      | | - Train/eval     | | - Schema check   |
| - Load (DWH)    | | - Register model | | - Anomaly detect |
| - Quality check  | | - Deploy/rollback| | - Alert          |
+------------------+ +------------------+ +------------------+
          |                  |                  |
          v                  v                  v
+------------------+ +------------------+ +------------------+
| Custom Operators | | Task Groups      | | Sensors          |
| - DataQuality    | | - Training       | | - DataFreshness  |
| - SparkSubmit    | | - Evaluation     | | - ExternalTask   |
| - SlackAlert     | | - Deployment     | | - S3Key          |
+------------------+ +------------------+ +------------------+
          |
          v
+-----------------------------------------------------------+
|                    Infrastructure                          |
| PostgreSQL (metadata) | Redis (Celery) | S3 (logs/artifacts)|
+-----------------------------------------------------------+
```

## Features

- **Dynamic DAG Factory** — generate DAGs from YAML config, no code changes needed
- **Custom Operators** — DataQualityOperator, SparkSubmitOperator with retry logic
- **Custom Sensors** — DataFreshnessSensor with configurable staleness thresholds
- **Task Groups** — organized, collapsible task hierarchies
- **Branching Logic** — conditional paths based on data quality scores
- **SLA Monitoring** — miss callbacks with Slack/PagerDuty alerting
- **Dataset-Aware Scheduling** — producer/consumer DAG triggering
- **XCom Patterns** — typed data passing between tasks
- **Testing** — DAG integrity tests, operator unit tests, integration tests

## Quick Start

```bash
# Clone and install
git clone <repo-url> && cd airflow-orchestration
cp .env.example .env

# Start Airflow stack
make up

# Access Airflow UI
open http://localhost:8080  # admin/admin

# Run DAG tests
make test

# Trigger a DAG manually
make trigger DAG=data_pipeline

# Import variables and connections
make setup
```

## Project Structure

```
dags/                    — DAG definitions
  data_pipeline_dag.py   — Full ETL orchestration
  dynamic_dag_factory.py — Config-driven DAG generation
  ml_training_dag.py     — ML pipeline with branching
  data_quality_dag.py    — Data validation with sensors
  backfill_dag.py        — Parameterized backfill pattern
plugins/                 — Custom components
  operators/             — Custom operators
  hooks/                 — Custom hooks
  sensors/               — Custom sensors
include/                 — SQL templates, configs
tests/                   — DAG and operator tests
configs/                 — Airflow variables, connections
scripts/                 — Setup and utility scripts
```

## Testing

```bash
make test              # All tests
make test-dags         # DAG integrity only
make test-operators    # Custom operator tests
make lint              # Ruff + mypy
```
