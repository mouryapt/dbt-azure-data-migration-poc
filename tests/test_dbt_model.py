"""Tests for dbt model management: sources, tests, materialisation, DAG ordering, and project summary."""
import pytest
from dbt.dbt_model import (
    DbtModel,
    DbtProject,
    DbtSource,
    DbtTest,
    Materialisation,
    ModelStatus,
    TestType,
)


@pytest.fixture
def project():
    return DbtProject("sales-modernisation", "analytics")


@pytest.fixture
def source():
    s = DbtSource("sqlserver_legacy", "legacydb", "dbo")
    s.add_table("orders")
    s.add_table("customers")
    return s


@pytest.fixture
def staging_model():
    return DbtModel("stg_orders", Materialisation.VIEW, "staging", "models/stg_orders.sql")


@pytest.fixture
def mart_model():
    return DbtModel("mart_sales", Materialisation.TABLE, "mart", "models/mart_sales.sql",
                    depends_on=["stg_orders"])


@pytest.fixture
def incremental_model():
    return DbtModel("inc_events", Materialisation.INCREMENTAL, "mart", "models/inc_events.sql",
                    depends_on=["stg_orders"])


@pytest.fixture
def not_null_test():
    return DbtTest("t-001", TestType.NOT_NULL, "stg_orders", "order_id")


@pytest.fixture
def unique_test():
    return DbtTest("t-002", TestType.UNIQUE, "stg_orders", "order_id")


@pytest.fixture
def accepted_values_test():
    return DbtTest("t-003", TestType.ACCEPTED_VALUES, "stg_orders", "status",
                   parameters={"values": ["open", "closed", "cancelled"]})


# DbtSource tests

def test_source_has_tables(source):
    assert source.table_count == 2


def test_source_has_table(source):
    assert source.has_table("orders")


def test_source_missing_table(source):
    assert not source.has_table("products")


def test_source_add_table(source):
    source.add_table("products")
    assert source.has_table("products")
    assert source.table_count == 3


def test_source_no_duplicate_tables(source):
    source.add_table("orders")
    assert source.table_count == 2


# DbtTest tests

def test_test_not_evaluated_by_default(not_null_test):
    assert not not_null_test.is_evaluated
    assert not_null_test.passed is None


def test_test_mark_passed(not_null_test):
    not_null_test.mark_passed()
    assert not_null_test.passed is True
    assert not_null_test.failures == 0


def test_test_mark_failed(not_null_test):
    not_null_test.mark_failed(23)
    assert not_null_test.passed is False
    assert not_null_test.failures == 23


def test_test_is_not_null(not_null_test):
    assert not_null_test.is_not_null


def test_test_is_unique(unique_test):
    assert unique_test.is_unique


def test_test_not_null_is_not_unique(not_null_test):
    assert not not_null_test.is_unique


# DbtModel tests

def test_model_starts_pending(staging_model):
    assert staging_model.status == ModelStatus.PENDING


def test_model_run(staging_model):
    staging_model.run(5000)
    assert staging_model.status == ModelStatus.PASSED
    assert staging_model.rows_affected == 5000


def test_model_fail(staging_model):
    staging_model.fail()
    assert staging_model.status == ModelStatus.FAILED


def test_model_skip(staging_model):
    staging_model.skip()
    assert staging_model.status == ModelStatus.SKIPPED


def test_model_is_incremental(incremental_model):
    assert incremental_model.is_incremental


def test_model_view_is_not_incremental(staging_model):
    assert not staging_model.is_incremental


def test_model_is_table(mart_model):
    assert mart_model.is_table


def test_model_has_dependencies(mart_model):
    assert mart_model.has_dependencies


def test_model_no_dependencies(staging_model):
    assert not staging_model.has_dependencies


def test_model_add_and_get_tests(staging_model, not_null_test, unique_test):
    staging_model.add_test(not_null_test)
    staging_model.add_test(unique_test)
    assert len(staging_model.get_tests()) == 2


def test_model_get_failed_tests(staging_model, not_null_test, unique_test):
    staging_model.add_test(not_null_test)
    staging_model.add_test(unique_test)
    not_null_test.mark_failed(10)
    unique_test.mark_passed()
    assert len(staging_model.get_failed_tests()) == 1


# DbtProject tests

def test_project_add_and_get_model(project, staging_model):
    project.add_model(staging_model)
    assert project.get_model("stg_orders") is not None


def test_project_get_unknown_model_returns_none(project):
    assert project.get_model("unknown") is None


def test_project_add_and_get_source(project, source):
    project.add_source(source)
    assert project.get_source("sqlserver_legacy") is not None


def test_project_execution_order(project, staging_model, mart_model, incremental_model):
    project.add_model(mart_model)
    project.add_model(incremental_model)
    project.add_model(staging_model)
    order = project.get_execution_order()
    assert order.index("stg_orders") < order.index("mart_sales")
    assert order.index("stg_orders") < order.index("inc_events")


def test_project_validate_clean(project, staging_model, mart_model):
    project.add_model(staging_model)
    project.add_model(mart_model)
    assert project.validate() == []


def test_project_validate_missing_dependency(project, mart_model):
    project.add_model(mart_model)  # depends on stg_orders which is not added
    errors = project.validate()
    assert any("stg_orders" in e for e in errors)


def test_project_get_incremental_models(project, staging_model, mart_model, incremental_model):
    project.add_model(staging_model)
    project.add_model(mart_model)
    project.add_model(incremental_model)
    incrementals = project.get_incremental_models()
    assert len(incrementals) == 1
    assert incrementals[0].model_name == "inc_events"


def test_project_get_failed_models(project, staging_model, mart_model):
    project.add_model(staging_model)
    project.add_model(mart_model)
    staging_model.fail()
    assert len(project.get_failed_models()) == 1


def test_project_get_passed_models(project, staging_model, mart_model):
    project.add_model(staging_model)
    project.add_model(mart_model)
    staging_model.run(3000)
    mart_model.run(1500)
    assert len(project.get_passed_models()) == 2


def test_project_summary(project, staging_model, mart_model, incremental_model, not_null_test, unique_test, source):
    staging_model.run(5000)
    mart_model.run(5000)
    incremental_model.fail()
    staging_model.add_test(not_null_test)
    staging_model.add_test(unique_test)
    not_null_test.mark_failed(5)
    unique_test.mark_passed()
    project.add_model(staging_model)
    project.add_model(mart_model)
    project.add_model(incremental_model)
    project.add_source(source)
    s = project.get_project_summary()
    assert s["total_models"] == 3
    assert s["passed_models"] == 2
    assert s["failed_models"] == 1
    assert s["incremental_models"] == 1
    assert s["total_sources"] == 1
    assert s["total_tests"] == 2
    assert s["failed_tests"] == 1
