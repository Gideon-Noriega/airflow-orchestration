"""Custom operator for running data quality checks against a database."""
from typing import Any

from airflow.models import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


class DataQualityOperator(BaseOperator):
    template_fields = ("sql", "table", "check_name")
    ui_color = "#89DA59"

    def __init__(
        self,
        table: str,
        check_name: str,
        check_type: str = "row_count",
        sql: str | None = None,
        threshold: float = 0.0,
        conn_id: str = "postgres_warehouse",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.table = table
        self.check_name = check_name
        self.check_type = check_type
        self.sql = sql
        self.threshold = threshold
        self.conn_id = conn_id

    def execute(self, context: Any) -> dict:
        hook = PostgresHook(postgres_conn_id=self.conn_id)

        if self.check_type == "row_count":
            result = self._check_row_count(hook)
        elif self.check_type == "null_rate":
            result = self._check_null_rate(hook)
        elif self.check_type == "custom_sql":
            result = self._check_custom_sql(hook)
        elif self.check_type == "freshness":
            result = self._check_freshness(hook)
        else:
            raise ValueError(f"Unknown check type: {self.check_type}")

        if not result["passed"]:
            self.log.error(
                "Quality check FAILED: %s on %s — value=%s, threshold=%s",
                self.check_name, self.table, result["value"], self.threshold,
            )
            raise ValueError(
                f"Data quality check failed: {self.check_name} on {self.table}"
            )

        self.log.info(
            "Quality check PASSED: %s on %s — value=%s",
            self.check_name, self.table, result["value"],
        )
        return result

    def _check_row_count(self, hook: PostgresHook) -> dict:
        sql = f"SELECT COUNT(*) FROM {self.table}"
        count = hook.get_first(sql)[0]
        return {
            "check": self.check_name,
            "table": self.table,
            "value": count,
            "threshold": self.threshold,
            "passed": count >= self.threshold,
        }

    def _check_null_rate(self, hook: PostgresHook) -> dict:
        sql = self.sql or f"SELECT COUNT(*) FILTER (WHERE id IS NULL)::float / COUNT(*) FROM {self.table}"
        rate = hook.get_first(sql)[0] or 0.0
        return {
            "check": self.check_name,
            "table": self.table,
            "value": rate,
            "threshold": self.threshold,
            "passed": rate <= self.threshold,
        }

    def _check_freshness(self, hook: PostgresHook) -> dict:
        sql = self.sql or f"SELECT EXTRACT(EPOCH FROM NOW() - MAX(updated_at))/3600 FROM {self.table}"
        hours_stale = hook.get_first(sql)[0] or 999.0
        return {
            "check": self.check_name,
            "table": self.table,
            "value": hours_stale,
            "threshold": self.threshold,
            "passed": hours_stale <= self.threshold,
        }

    def _check_custom_sql(self, hook: PostgresHook) -> dict:
        if not self.sql:
            raise ValueError("custom_sql check requires 'sql' parameter")
        value = hook.get_first(self.sql)[0]
        return {
            "check": self.check_name,
            "table": self.table,
            "value": value,
            "threshold": self.threshold,
            "passed": value >= self.threshold if self.threshold >= 0 else value <= abs(self.threshold),
        }
