"""SQL Server to Azure migration: schema mapping, cleansing rules, migration tasks, and reconciliation."""
from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class MigrationStatus(Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    VALIDATED = "validated"


class CleansingRuleType(Enum):
    TRIM_WHITESPACE = "trim_whitespace"
    REPLACE_NULL = "replace_null"
    STANDARDISE_DATE = "standardise_date"
    REMOVE_DUPLICATES = "remove_duplicates"
    CAST_TYPE = "cast_type"


class DataType(Enum):
    INT = "int"
    BIGINT = "bigint"
    VARCHAR = "varchar"
    NVARCHAR = "nvarchar"
    DATETIME = "datetime"
    DATE = "date"
    DECIMAL = "decimal"
    BIT = "bit"


@dataclass
class ColumnMapping:
    source_column: str
    source_type: DataType
    target_column: str
    target_type: DataType
    is_nullable: bool = True
    transform_expression: str = ""

    @property
    def requires_cast(self) -> bool:
        return self.source_type != self.target_type

    @property
    def has_transform(self) -> bool:
        return bool(self.transform_expression)


@dataclass
class CleansingRule:
    rule_id: str
    rule_type: CleansingRuleType
    column: str
    parameters: dict = field(default_factory=dict)
    _rows_cleaned: int = field(default=0, init=False)
    _applied: bool = field(default=False, init=False)

    def apply(self, rows_cleaned: int) -> None:
        self._rows_cleaned = rows_cleaned
        self._applied = True

    @property
    def rows_cleaned(self) -> int:
        return self._rows_cleaned

    @property
    def is_applied(self) -> bool:
        return self._applied


@dataclass
class ReconciliationResult:
    source_count: int
    target_count: int
    tolerance_pct: float = 0.5

    @property
    def variance_pct(self) -> float:
        if self.source_count == 0:
            return 0.0
        return abs(self.source_count - self.target_count) / self.source_count * 100

    @property
    def is_within_tolerance(self) -> bool:
        return self.variance_pct <= self.tolerance_pct

    @property
    def row_difference(self) -> int:
        return abs(self.source_count - self.target_count)


@dataclass
class MigrationTask:
    task_id: str
    source_table: str
    target_table: str
    column_mappings: list[ColumnMapping] = field(default_factory=list)
    cleansing_rules: list[CleansingRule] = field(default_factory=list)
    _status: MigrationStatus = field(default=MigrationStatus.PENDING, init=False)
    _rows_migrated: int = field(default=0, init=False)
    _reconciliation: Optional[ReconciliationResult] = field(default=None, init=False)

    def start(self) -> None:
        self._status = MigrationStatus.IN_PROGRESS

    def complete(self, rows_migrated: int) -> None:
        self._status = MigrationStatus.COMPLETED
        self._rows_migrated = rows_migrated

    def fail(self) -> None:
        self._status = MigrationStatus.FAILED

    def validate(self, reconciliation: ReconciliationResult) -> None:
        self._reconciliation = reconciliation
        if reconciliation.is_within_tolerance:
            self._status = MigrationStatus.VALIDATED

    @property
    def status(self) -> MigrationStatus:
        return self._status

    @property
    def rows_migrated(self) -> int:
        return self._rows_migrated

    @property
    def reconciliation(self) -> Optional[ReconciliationResult]:
        return self._reconciliation

    @property
    def is_validated(self) -> bool:
        return self._status == MigrationStatus.VALIDATED

    @property
    def cast_columns(self) -> list[ColumnMapping]:
        return [c for c in self.column_mappings if c.requires_cast]

    @property
    def transform_columns(self) -> list[ColumnMapping]:
        return [c for c in self.column_mappings if c.has_transform]


@dataclass
class SqlMigrationPlan:
    plan_name: str
    source_system: str
    target_system: str
    _tasks: dict[str, MigrationTask] = field(default_factory=dict, init=False)

    def add_task(self, task: MigrationTask) -> None:
        self._tasks[task.task_id] = task

    def get_task(self, task_id: str) -> Optional[MigrationTask]:
        return self._tasks.get(task_id)

    def get_completed_tasks(self) -> list[MigrationTask]:
        return [t for t in self._tasks.values()
                if t.status in (MigrationStatus.COMPLETED, MigrationStatus.VALIDATED)]

    def get_failed_tasks(self) -> list[MigrationTask]:
        return [t for t in self._tasks.values() if t.status == MigrationStatus.FAILED]

    def get_validated_tasks(self) -> list[MigrationTask]:
        return [t for t in self._tasks.values() if t.is_validated]

    def get_total_rows_migrated(self) -> int:
        return sum(t.rows_migrated for t in self._tasks.values())

    def get_plan_summary(self) -> dict:
        tasks = list(self._tasks.values())
        return {
            "plan_name": self.plan_name,
            "source_system": self.source_system,
            "target_system": self.target_system,
            "total_tasks": len(tasks),
            "completed": len(self.get_completed_tasks()),
            "failed": len(self.get_failed_tasks()),
            "validated": len(self.get_validated_tasks()),
            "total_rows_migrated": self.get_total_rows_migrated(),
        }
