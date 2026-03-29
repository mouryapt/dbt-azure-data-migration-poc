# dbt Azure Data Migration POC

Data Engineer POC demonstrating dbt model management with sources, tests (not_null/unique/accepted_values), materialisation types (table/view/incremental/ephemeral), and topological DAG execution ordering, plus SQL Server to Azure migration pipeline with schema column mapping, data cleansing rules, reconciliation validation, and migration task lifecycle — built for enterprise ADF/dbt/Databricks data migration and modernisation delivery.

## Architecture

```
dbt Azure Data Migration POC
├── dbt/dbt_model.py          ← dbt Model & Project Management
│   ├── DbtSource             ← Legacy SQL Server source: database/schema/tables registry, has_table(), table_count
│   ├── DbtTest               ← NOT_NULL/UNIQUE/ACCEPTED_VALUES/RELATIONSHIPS test: mark_passed/mark_failed with failures count
│   ├── DbtModel              ← TABLE/VIEW/INCREMENTAL/EPHEMERAL model: run/fail/skip lifecycle, test management, depends_on
│   └── DbtProject            ← Project registry: topological execution ordering, dependency validation, failed/passed queries, summary
└── migration/sql_migration.py ← SQL Server to Azure Migration Pipeline
    ├── ColumnMapping         ← Source-to-target column mapping: requires_cast (type change detection), has_transform (expression)
    ├── CleansingRule         ← TRIM_WHITESPACE/REPLACE_NULL/STANDARDISE_DATE/REMOVE_DUPLICATES/CAST_TYPE: apply() with rows_cleaned
    ├── ReconciliationResult  ← Source/target row count reconciliation: variance_pct, is_within_tolerance, row_difference
    ├── MigrationTask         ← Migration task lifecycle: start/complete/fail/validate with rows_migrated, cast_columns, transform_columns
    └── SqlMigrationPlan      ← Plan registry: completed/failed/validated task queries, total_rows_migrated, plan summary
```

## Modules

### `dbt/dbt_model.py`
dbt model and project management:
- `DbtSource` — legacy SQL Server source definition: database, schema, table registry with `add_table()`, `has_table()`, `table_count`
- `DbtTest` — dbt data test (NOT_NULL/UNIQUE/ACCEPTED_VALUES/RELATIONSHIPS): `mark_passed()`/`mark_failed(failures)` lifecycle; `is_evaluated`, `is_not_null`, `is_unique`
- `DbtModel` — dbt model (TABLE/VIEW/INCREMENTAL/EPHEMERAL): `run(rows_affected)`/`fail()`/`skip()` lifecycle; test management; `is_incremental`, `is_table`, `has_dependencies`
- `DbtProject` — project registry: topological `get_execution_order()` respecting `depends_on`, `validate()` for missing dependencies, `get_incremental_models()`, project summary

### `migration/sql_migration.py`
SQL Server to Azure migration pipeline:
- `ColumnMapping` — source-to-target column schema mapping: `requires_cast` (detects type changes INT→BIGINT etc.), `has_transform` (expression present)
- `CleansingRule` — data cleansing operation (TRIM_WHITESPACE/REPLACE_NULL/STANDARDISE_DATE/REMOVE_DUPLICATES/CAST_TYPE): `apply(rows_cleaned)`, `is_applied`
- `ReconciliationResult` — row count reconciliation: `variance_pct`, `is_within_tolerance` (configurable tolerance %), `row_difference`
- `MigrationTask` — migration task lifecycle: `start()`/`complete(rows_migrated)`/`fail()`/`validate(reconciliation)`; `is_validated`, `cast_columns`, `transform_columns`
- `SqlMigrationPlan` — plan registry: completed/failed/validated task queries, `get_total_rows_migrated()`, plan summary

## Running Tests

```bash
python -m pytest tests/ -v
```

**60 tests | 2 modules | 100% passing**

Test coverage:
- `test_dbt_model.py` — 30 tests: DbtSource tables/add/no-duplicates, DbtTest pass/fail/evaluated/is-not-null/is-unique, DbtModel run/fail/skip/incremental/table/dependencies/tests, DbtProject add/get/execution-order/validate/incremental-filter/failed/passed/summary
- `test_sql_migration.py` — 30 tests: ColumnMapping cast/no-cast/transform, CleansingRule apply/rows-cleaned/parameters, ReconciliationResult within/exceeds-tolerance/variance/row-diff/zero-source, MigrationTask start/complete/fail/validate/reconciliation/cast-columns/transform-columns, SqlMigrationPlan add/get/completed/failed/validated/total-rows/summary
