"""Sensor that waits until source data is fresh enough to process."""
from datetime import timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context


class DataFreshnessSensor(BaseSensorOperator):
    template_fields = ("table", "timestamp_column", "schema")
    ui_color = "#44B5E2"

    def __init__(
        self,
        table: str,
        timestamp_column: str = "updated_at",
        schema: str = "public",
        max_staleness: timedelta = timedelta(hours=1),
        min_row_count: int = 0,
        conn_id: str = "postgres_warehouse",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.table = table
        self.timestamp_column = timestamp_column
        self.schema = schema
        self.max_staleness = max_staleness
        self.min_row_count = min_row_count
        self.conn_id = conn_id

    def poke(self, context: Context) -> bool:
        hook = PostgresHook(postgres_conn_id=self.conn_id)

        freshness_sql = (
            f"SELECT EXTRACT(EPOCH FROM NOW() - MAX({self.timestamp_column}))/60 "
            f"FROM {self.schema}.{self.table}"
        )
        minutes_stale = hook.get_first(freshness_sql)[0]

        if minutes_stale is None:
            self.log.warning("Table %s.%s has no data", self.schema, self.table)
            return False

        max_minutes = self.max_staleness.total_seconds() / 60
        if minutes_stale > max_minutes:
            self.log.info(
                "%s.%s is %.1f minutes stale (threshold: %.1f)",
                self.schema, self.table, minutes_stale, max_minutes,
            )
            return False

        if self.min_row_count > 0:
            count_sql = f"SELECT COUNT(*) FROM {self.schema}.{self.table}"
            row_count = hook.get_first(count_sql)[0]
            if row_count < self.min_row_count:
                self.log.info(
                    "%s.%s has %d rows (minimum: %d)",
                    self.schema, self.table, row_count, self.min_row_count,
                )
                return False

        self.log.info(
            "%s.%s is fresh (%.1f minutes old)", self.schema, self.table, minutes_stale
        )
        return True
