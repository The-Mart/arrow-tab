from __future__ import annotations

import tempfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import pyarrow as pa
import pyarrow.compute as pc
from tableauhyperapi import (
    Connection,
    CreateMode,
    HyperProcess,
    TableDefinition,
    Telemetry,
)
from tableauhyperapi.sql import escape_string_literal

from ._paths import safe_filename

if TYPE_CHECKING:
    from arrow_tab.core.pipeline import ArrowTabPipeline


class BuiltHyper(NamedTuple):
    hyper_path: Path
    row_count: int


def _cast_batch(batch: pa.RecordBatch, target_schema: pa.Schema) -> pa.RecordBatch:
    """Cast a batch to the Hyper-compatible schema.

    Overflow checks stay on (a uint64 above 2**63-1 raises ArrowInvalid);
    sub-microsecond precision is dropped, since Hyper stores times and
    timestamps in microseconds.
    """
    columns = [
        pc.cast(
            column,
            options=pc.CastOptions(target_type=field.type, allow_time_truncate=True),
        )
        for column, field in zip(batch.columns, target_schema)
    ]
    return pa.RecordBatch.from_arrays(columns, schema=target_schema)


def build_hyper_database(
    arrow_tab_pipelines_name: str,
    reader: pa.RecordBatchReader,
    datasource_name: str,
    table_definition: TableDefinition,
    target_schema: pa.Schema,
    hyper_home_dir: Path,
    temp_dir: Path,
    log_dir: Path,
) -> BuiltHyper:
    hyper_home_dir.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)

    hyper_parameters = {
        "log_dir": str(log_dir),
        "log_file_max_count": "5",
        "log_file_size_limit": "100M",
    }

    safe_name = safe_filename(datasource_name).replace(" ", "_").lower()
    safe_pipeline = safe_filename(arrow_tab_pipelines_name)
    hyper_path = (hyper_home_dir / f"{safe_name}__{safe_pipeline}.hyper").as_posix()

    with tempfile.TemporaryDirectory(dir=temp_dir, prefix=f"{safe_pipeline}-") as tmp:
        arrow_path = Path(tmp) / "data.arrows"
        with pa.OSFile(str(arrow_path), "wb") as sink:
            with pa.ipc.new_stream(sink, target_schema) as writer:
                for batch in reader:
                    writer.write_batch(_cast_batch(batch, target_schema))

        with HyperProcess(
            Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
            parameters=hyper_parameters,
        ) as hyper:
            with Connection(
                endpoint=hyper.endpoint,
                database=hyper_path,
                create_mode=CreateMode.CREATE_AND_REPLACE,
            ) as conn:
                conn.catalog.create_schema_if_not_exists(
                    table_definition.table_name.schema_name
                )
                conn.catalog.create_table(table_definition)
                row_count = conn.execute_command(
                    f"COPY {table_definition.table_name} "
                    f"FROM {escape_string_literal(str(arrow_path))} "
                    f"WITH (FORMAT ARROWSTREAM)"
                )
    return BuiltHyper(Path(hyper_path), row_count)


@dataclass(frozen=True)
class BuildInfo:
    datasource_name: str
    pipeline: ArrowTabPipeline
    built_hyper: BuiltHyper | None
    start_time: datetime
    end_time: datetime
    was_succesful: bool
    build_path: Path
    error: str | None = None

    @property
    def pipeline_name(self):
        return self.pipeline.pipeline_name

    def to_dict(self) -> dict[str, Any]:
        return {
            "step": "build",
            "pipeline_name": self.pipeline_name,
            "datasource_name": self.datasource_name,
            "was_succesful": self.was_succesful,
            "start_time": self.start_time.isoformat(),
            "end_time": self.end_time.isoformat(),
            "duration_seconds": (self.end_time - self.start_time).total_seconds(),
            "hyper_path": str(self.built_hyper.hyper_path) if self.built_hyper else None,
            "row_count": self.built_hyper.row_count if self.built_hyper else None,
            "error": self.error,
        }

    def __str__(self):
        header = (
            f"The BUILD of the {self.pipeline_name} pipeline "
            f"for the {self.datasource_name} datasource "
        )
        if self.was_succesful and self.built_hyper is not None:
            outcome = (
                f"was completed SUCCESSFULLY, loading {self.built_hyper.row_count} rows "
                f"into {self.built_hyper.hyper_path}."
            )
        else:
            outcome = f"was completed with ERRORS: {self.error}"
        return (
            header
            + outcome
            + "\n"
            + f"For more details, look at the stored BUILD INFO in: {self.build_path}"
        )
