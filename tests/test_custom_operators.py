"""Unit tests for custom operators."""
import pytest
from unittest.mock import MagicMock, patch

from plugins.operators.data_quality_operator import DataQualityOperator


class TestDataQualityOperator:
    def setup_method(self):
        self.context = {"ti": MagicMock()}

    @patch("plugins.operators.data_quality_operator.PostgresHook")
    def test_row_count_passes(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        mock_hook.get_first.return_value = [5000]

        op = DataQualityOperator(
            task_id="test_row_count",
            table="raw.transactions",
            check_name="min_rows",
            check_type="row_count",
            threshold=1000,
        )
        result = op.execute(self.context)
        assert result["passed"] is True
        assert result["value"] == 5000

    @patch("plugins.operators.data_quality_operator.PostgresHook")
    def test_row_count_fails(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        mock_hook.get_first.return_value = [50]

        op = DataQualityOperator(
            task_id="test_row_count",
            table="raw.transactions",
            check_name="min_rows",
            check_type="row_count",
            threshold=1000,
        )
        with pytest.raises(ValueError, match="Data quality check failed"):
            op.execute(self.context)

    @patch("plugins.operators.data_quality_operator.PostgresHook")
    def test_null_rate_passes(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        mock_hook.get_first.return_value = [0.02]

        op = DataQualityOperator(
            task_id="test_nulls",
            table="raw.transactions",
            check_name="null_check",
            check_type="null_rate",
            threshold=0.05,
        )
        result = op.execute(self.context)
        assert result["passed"] is True

    @patch("plugins.operators.data_quality_operator.PostgresHook")
    def test_freshness_fails(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        mock_hook.get_first.return_value = [10.5]

        op = DataQualityOperator(
            task_id="test_fresh",
            table="raw.transactions",
            check_name="freshness",
            check_type="freshness",
            threshold=3.0,
        )
        with pytest.raises(ValueError):
            op.execute(self.context)

    def test_unknown_check_type_raises(self):
        op = DataQualityOperator(
            task_id="test_unknown",
            table="raw.transactions",
            check_name="unknown",
            check_type="nonexistent",
        )
        with pytest.raises(ValueError, match="Unknown check type"):
            op.execute(self.context)
