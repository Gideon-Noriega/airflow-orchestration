# Architecture

## Overview

This project demonstrates production-grade Apache Airflow patterns for a fintech data platform.

## DAG Patterns

### 1. Data Pipeline (ETL)
Full extract-transform-load with task groups, XCom data passing, and dataset-aware scheduling.
- Parallel extraction from multiple sources
- Grouped transformations (dedup → enrich → aggregate)
- Dataset outlets trigger downstream consumers

### 2. Dynamic DAG Factory
Config-driven DAG generation — add a YAML block, get a new DAG without writing Python.
- Single factory file generates N DAGs
- Pipeline config defines sources, transforms, targets
- Supports different schedules, owners, retry policies per pipeline

### 3. ML Training Pipeline
Branching logic for conditional model deployment.
- Parallel model training (XGBoost, LightGBM, Neural Net)
- Champion selection based on F1 score
- BranchPythonOperator for deploy-or-skip decision
- Dataset outlets notify serving infrastructure

### 4. Data Quality Checks
Periodic validation with alerting.
- Freshness, null rate, duplicate rate, row count checks
- Configurable thresholds
- Branch to alert or log based on results

### 5. Parameterized Backfill
Manual trigger with validated parameters and batch processing.
- Date range validation (max 365 days)
- Automatic batching by configurable window
- Dry-run mode for safe testing
- Dynamic task mapping (expand)

## Custom Components

### Operators
- **DataQualityOperator** — flexible SQL-based quality checks with threshold validation
- **EnhancedSparkSubmitOperator** — Spark job submission with timeout and monitoring

### Hooks
- **CustomApiHook** — authenticated REST API with retry strategy and connection management

### Sensors
- **DataFreshnessSensor** — polls database for data recency before proceeding

## Testing Strategy

1. **DAG Integrity** — no import errors, no cycles, proper ownership/tags
2. **Operator Unit Tests** — mock database hooks, test pass/fail logic
3. **Integration Tests** — full DAG runs against test database (CI with postgres service)
