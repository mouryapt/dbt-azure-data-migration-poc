"""Tests for SQL Server to Azure migration: schema mapping, cleansing, reconciliation, and migration plan."""
import pytest
from migration.sql_migration import (
    CleansingRule,
    CleansingRuleType,
    ColumnMapping,
    DataType,
    MigrationStatus,
    MigrationTask,
    ReconciliationResult,
    SqlMigrationPlan,
)


@pytest.fixture
def plan():
    return SqlMigrationPlan("legacy-to-azure", "SQL Server 2012", "Azure Databricks Delta Lake")


@pytest.fixture
def orders_task():
    return MigrationTask("task-001", "dbo.Orders", "silver.orders")


@pytest.fixture
def customers_task():
    return MigrationTask("task-002", "dbo.Customers", "silver.customers")


@pytest.fixture
def int_to_bigint_mapping():
    return ColumnMapping("order_id", DataType.INT, "order_id", DataType.BIGINT, is_nullable=False)


@pytest.fixture
def varchar_mapping():
    return ColumnMapping("customer_name", DataType.NVARCHAR, "customer_name", DataType.NVARCHAR,
                         transform_expression="TRIM(customer_name)")


@pytest.fixture
def trim_rule():
    return CleansingRule("cr-001", CleansingRuleType.TRIM_WHITESPACE, "customer_name")


@pytest.fixture
def null_replace_rule():
    return CleansingRule("cr-002", CleansingRuleType.REPLACE_NULL, "region",
                         parameters={"default_value": "UNKNOWN"})


@pytest.fixture
def clean_reconciliation():
    return ReconciliationResult(source_count=100000, target_count=99800, tolerance_pct=0.5)


@pytest.fixture
def bad_reconciliation():
    return ReconciliationResult(source_count=100000, target_count=95000, tolerance_pct=0.5)


# ColumnMapping tests

def test_mapping_requires_cast(int_to_bigint_mapping):
    assert int_to_bigint_mapping.requires_cast


def test_mapping_same_type_no_cast():
    m = ColumnMapping("amount", DataType.DECIMAL, "amount", DataType.DECIMAL)
    assert not m.requires_cast


def test_mapping_has_transform(varchar_mapping):
    assert varchar_mapping.has_transform


def test_mapping_no_transform(int_to_bigint_mapping):
    assert not int_to_bigint_mapping.has_transform


# CleansingRule tests

def test_cleansing_rule_not_applied_by_default(trim_rule):
    assert not trim_rule.is_applied
    assert trim_rule.rows_cleaned == 0


def test_cleansing_rule_apply(trim_rule):
    trim_rule.apply(2500)
    assert trim_rule.is_applied
    assert trim_rule.rows_cleaned == 2500


def test_cleansing_rule_with_parameters(null_replace_rule):
    assert null_replace_rule.parameters["default_value"] == "UNKNOWN"


# ReconciliationResult tests

def test_reconciliation_variance_within_tolerance(clean_reconciliation):
    assert clean_reconciliation.is_within_tolerance


def test_reconciliation_variance_exceeds_tolerance(bad_reconciliation):
    assert not bad_reconciliation.is_within_tolerance


def test_reconciliation_variance_pct(clean_reconciliation):
    assert clean_reconciliation.variance_pct == pytest.approx(0.2)


def test_reconciliation_row_difference(clean_reconciliation):
    assert clean_reconciliation.row_difference == 200


def test_reconciliation_zero_source():
    r = ReconciliationResult(0, 0)
    assert r.variance_pct == 0.0


# MigrationTask lifecycle tests

def test_task_starts_pending(orders_task):
    assert orders_task.status == MigrationStatus.PENDING


def test_task_start(orders_task):
    orders_task.start()
    assert orders_task.status == MigrationStatus.IN_PROGRESS


def test_task_complete(orders_task):
    orders_task.start()
    orders_task.complete(50000)
    assert orders_task.status == MigrationStatus.COMPLETED
    assert orders_task.rows_migrated == 50000


def test_task_fail(orders_task):
    orders_task.start()
    orders_task.fail()
    assert orders_task.status == MigrationStatus.FAILED


def test_task_validate_within_tolerance(orders_task, clean_reconciliation):
    orders_task.complete(99800)
    orders_task.validate(clean_reconciliation)
    assert orders_task.is_validated
    assert orders_task.status == MigrationStatus.VALIDATED


def test_task_validate_exceeds_tolerance(orders_task, bad_reconciliation):
    orders_task.complete(95000)
    orders_task.validate(bad_reconciliation)
    assert not orders_task.is_validated
    assert orders_task.status == MigrationStatus.COMPLETED


def test_task_reconciliation_stored(orders_task, clean_reconciliation):
    orders_task.complete(99800)
    orders_task.validate(clean_reconciliation)
    assert orders_task.reconciliation is not None
    assert orders_task.reconciliation.source_count == 100000


def test_task_cast_columns(orders_task, int_to_bigint_mapping, varchar_mapping):
    orders_task.column_mappings.append(int_to_bigint_mapping)
    orders_task.column_mappings.append(varchar_mapping)
    casts = orders_task.cast_columns
    assert len(casts) == 1
    assert casts[0].source_column == "order_id"


def test_task_transform_columns(orders_task, int_to_bigint_mapping, varchar_mapping):
    orders_task.column_mappings.append(int_to_bigint_mapping)
    orders_task.column_mappings.append(varchar_mapping)
    transforms = orders_task.transform_columns
    assert len(transforms) == 1
    assert transforms[0].source_column == "customer_name"


# SqlMigrationPlan tests

def test_plan_add_and_get_task(plan, orders_task):
    plan.add_task(orders_task)
    assert plan.get_task("task-001") is not None


def test_plan_get_unknown_task_returns_none(plan):
    assert plan.get_task("unknown") is None


def test_plan_get_completed_tasks(plan, orders_task, customers_task):
    orders_task.complete(50000)
    customers_task.start()
    customers_task.fail()
    plan.add_task(orders_task)
    plan.add_task(customers_task)
    assert len(plan.get_completed_tasks()) == 1


def test_plan_get_failed_tasks(plan, orders_task, customers_task):
    orders_task.fail()
    customers_task.complete(10000)
    plan.add_task(orders_task)
    plan.add_task(customers_task)
    assert len(plan.get_failed_tasks()) == 1


def test_plan_get_validated_tasks(plan, orders_task, customers_task, clean_reconciliation):
    orders_task.complete(99800)
    orders_task.validate(clean_reconciliation)
    customers_task.complete(10000)
    plan.add_task(orders_task)
    plan.add_task(customers_task)
    assert len(plan.get_validated_tasks()) == 1


def test_plan_total_rows_migrated(plan, orders_task, customers_task):
    orders_task.complete(50000)
    customers_task.complete(10000)
    plan.add_task(orders_task)
    plan.add_task(customers_task)
    assert plan.get_total_rows_migrated() == 60000


def test_plan_summary(plan, orders_task, customers_task, clean_reconciliation):
    orders_task.complete(50000)
    orders_task.validate(clean_reconciliation)
    customers_task.fail()
    plan.add_task(orders_task)
    plan.add_task(customers_task)
    s = plan.get_plan_summary()
    assert s["total_tasks"] == 2
    assert s["completed"] == 1
    assert s["failed"] == 1
    assert s["validated"] == 1
    assert s["total_rows_migrated"] == 50000
    assert s["source_system"] == "SQL Server 2012"
