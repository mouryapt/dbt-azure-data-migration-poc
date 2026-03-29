"""dbt model management: sources, models, tests, materialisation types, and DAG dependency ordering."""
from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class Materialisation(Enum):
    TABLE = "table"
    VIEW = "view"
    INCREMENTAL = "incremental"
    EPHEMERAL = "ephemeral"


class TestType(Enum):
    NOT_NULL = "not_null"
    UNIQUE = "unique"
    ACCEPTED_VALUES = "accepted_values"
    RELATIONSHIPS = "relationships"


class ModelStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    PASSED = "passed"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class DbtSource:
    source_name: str
    database: str
    schema: str
    tables: list[str] = field(default_factory=list)
    description: str = ""

    def add_table(self, table: str) -> None:
        if table not in self.tables:
            self.tables.append(table)

    @property
    def table_count(self) -> int:
        return len(self.tables)

    def has_table(self, table: str) -> bool:
        return table in self.tables


@dataclass
class DbtTest:
    test_id: str
    test_type: TestType
    model_name: str
    column_name: str
    parameters: dict = field(default_factory=dict)
    _passed: Optional[bool] = field(default=None, init=False)
    _failures: int = field(default=0, init=False)

    def mark_passed(self) -> None:
        self._passed = True
        self._failures = 0

    def mark_failed(self, failures: int) -> None:
        self._passed = False
        self._failures = failures

    @property
    def passed(self) -> Optional[bool]:
        return self._passed

    @property
    def failures(self) -> int:
        return self._failures

    @property
    def is_evaluated(self) -> bool:
        return self._passed is not None

    @property
    def is_not_null(self) -> bool:
        return self.test_type == TestType.NOT_NULL

    @property
    def is_unique(self) -> bool:
        return self.test_type == TestType.UNIQUE


@dataclass
class DbtModel:
    model_name: str
    materialisation: Materialisation
    schema: str
    sql_path: str
    depends_on: list[str] = field(default_factory=list)
    description: str = ""
    tags: list[str] = field(default_factory=list)
    _status: ModelStatus = field(default=ModelStatus.PENDING, init=False)
    _rows_affected: Optional[int] = field(default=None, init=False)
    _tests: list[DbtTest] = field(default_factory=list, init=False)

    def run(self, rows_affected: int) -> None:
        self._status = ModelStatus.PASSED
        self._rows_affected = rows_affected

    def fail(self) -> None:
        self._status = ModelStatus.FAILED

    def skip(self) -> None:
        self._status = ModelStatus.SKIPPED

    def add_test(self, test: DbtTest) -> None:
        self._tests.append(test)

    def get_tests(self) -> list[DbtTest]:
        return list(self._tests)

    def get_failed_tests(self) -> list[DbtTest]:
        return [t for t in self._tests if t.passed is False]

    @property
    def status(self) -> ModelStatus:
        return self._status

    @property
    def rows_affected(self) -> Optional[int]:
        return self._rows_affected

    @property
    def is_incremental(self) -> bool:
        return self.materialisation == Materialisation.INCREMENTAL

    @property
    def is_table(self) -> bool:
        return self.materialisation == Materialisation.TABLE

    @property
    def has_dependencies(self) -> bool:
        return bool(self.depends_on)


@dataclass
class DbtProject:
    project_name: str
    target_schema: str
    _models: dict[str, DbtModel] = field(default_factory=dict, init=False)
    _sources: dict[str, DbtSource] = field(default_factory=dict, init=False)

    def add_model(self, model: DbtModel) -> None:
        self._models[model.model_name] = model

    def get_model(self, model_name: str) -> Optional[DbtModel]:
        return self._models.get(model_name)

    def add_source(self, source: DbtSource) -> None:
        self._sources[source.source_name] = source

    def get_source(self, source_name: str) -> Optional[DbtSource]:
        return self._sources.get(source_name)

    def get_models_by_materialisation(self, mat: Materialisation) -> list[DbtModel]:
        return [m for m in self._models.values() if m.materialisation == mat]

    def get_incremental_models(self) -> list[DbtModel]:
        return self.get_models_by_materialisation(Materialisation.INCREMENTAL)

    def get_execution_order(self) -> list[str]:
        """Topological sort of models by depends_on."""
        visited: set[str] = set()
        order: list[str] = []

        def visit(name: str) -> None:
            if name in visited:
                return
            visited.add(name)
            model = self._models.get(name)
            if model:
                for dep in model.depends_on:
                    visit(dep)
                order.append(name)

        for name in self._models:
            visit(name)
        return order

    def get_failed_models(self) -> list[DbtModel]:
        return [m for m in self._models.values() if m.status == ModelStatus.FAILED]

    def get_passed_models(self) -> list[DbtModel]:
        return [m for m in self._models.values() if m.status == ModelStatus.PASSED]

    def validate(self) -> list[str]:
        errors: list[str] = []
        for model in self._models.values():
            for dep in model.depends_on:
                if dep not in self._models:
                    errors.append(f"Model '{model.model_name}' depends on unknown model '{dep}'")
        return errors

    def get_project_summary(self) -> dict:
        models = list(self._models.values())
        all_tests = [t for m in models for t in m.get_tests()]
        return {
            "project_name": self.project_name,
            "total_models": len(models),
            "passed_models": len(self.get_passed_models()),
            "failed_models": len(self.get_failed_models()),
            "incremental_models": len(self.get_incremental_models()),
            "total_sources": len(self._sources),
            "total_tests": len(all_tests),
            "failed_tests": len([t for t in all_tests if t.passed is False]),
        }
