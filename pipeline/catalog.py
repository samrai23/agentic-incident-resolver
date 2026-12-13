"""The monitored pipelines as described by `config/pipelines.yaml` (healthy-state facts only)."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

DEFAULT_PATH = Path(__file__).resolve().parents[1] / "config" / "pipelines.yaml"


class StepSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    file: str
    reads: tuple[str, ...] = ()


class PipelineSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    repo_dir: str
    steps: dict[str, StepSpec]

    def step_file(self, step: str) -> str | None:
        spec = self.steps.get(step)
        return f"{self.repo_dir}/{spec.file}" if spec else None


class ValueRange(BaseModel):
    """Bounds a column's values must satisfy (any subset of gt/ge/lt/le)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    gt: float | None = None
    ge: float | None = None
    lt: float | None = None
    le: float | None = None

    def sql(self, col: str) -> str:
        """Predicate that is TRUE for a violating (non-null) value."""
        ops = {"gt": "<=", "ge": "<", "lt": ">=", "le": ">"}
        parts = [f"{col} {ops[k]} {v!r}" for k, v in self.model_dump().items() if v is not None]
        return " OR ".join(parts) or "FALSE"

    def describe(self) -> str:
        sym = {"gt": ">", "ge": ">=", "lt": "<", "le": "<="}
        return " and ".join(
            f"{sym[k]} {v:g}" for k, v in self.model_dump().items() if v is not None
        )


class TableSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    name: str
    schema_: dict[str, str] = Field(alias="schema")
    key_columns: tuple[str, ...] = ()
    date_column: str | None = None
    frequency: str | None = None  # D | W
    freshness_days: int = 14  # latest date may be at most this old
    min_rows: int | None = None  # healthy volume bounds (row_count check)
    max_rows: int | None = None
    # Value contracts: column -> bounds, e.g. {"baseline_sales": {"gt": 0}} (value_range check)
    ranges: dict[str, ValueRange] = Field(default_factory=dict)


class Catalog(BaseModel):
    model_config = ConfigDict(frozen=True)

    pipelines: dict[str, PipelineSpec]
    tables: dict[str, TableSpec]

    def pipeline_of_workflow(self, workflow: str) -> PipelineSpec | None:
        """`sales-forecast-x7k2p` -> sales-forecast (longest known prefix wins)."""
        best: PipelineSpec | None = None
        for name, spec in self.pipelines.items():
            if workflow.startswith(name + "-") and (best is None or len(name) > len(best.name)):
                best = spec
        return best

    def tables_read_by(self, pipeline: str, step: str) -> tuple[str, ...]:
        spec = self.pipelines.get(pipeline)
        step_spec = spec.steps.get(step) if spec else None
        return step_spec.reads if step_spec else ()


def load_catalog(path: Path = DEFAULT_PATH) -> Catalog:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    pipelines = {name: PipelineSpec(name=name, **body) for name, body in raw["pipelines"].items()}
    tables = {name: TableSpec(name=name, **body) for name, body in raw["tables"].items()}
    for p in pipelines.values():
        for step, s in p.steps.items():
            unknown = set(s.reads) - set(tables)
            if unknown:
                raise ValueError(f"{path}: {p.name}/{step} reads unknown tables {sorted(unknown)}")
    return Catalog(pipelines=pipelines, tables=tables)


@lru_cache(maxsize=1)
def get_catalog() -> Catalog:
    return load_catalog()
