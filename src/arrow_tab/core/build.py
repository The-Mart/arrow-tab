import tempfile
from pathlib import Path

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
) -> int:
    hyper_home_dir.mkdir(parents=True, exist_ok=True)
    temp_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)

    hyper_parameters = {
        "log_dir": str(log_dir),
        "log_file_max_count": "5",
        "log_file_size_limit": "100M",
    }

    safe_name = datasource_name.replace(" ", "_").lower()
    hyper_path = (
        hyper_home_dir / f"{safe_name}__{arrow_tab_pipelines_name}.hyper"
    ).as_posix()

    with tempfile.TemporaryDirectory(
        dir=temp_dir, prefix=f"{arrow_tab_pipelines_name}-"
    ) as tmp:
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
    return row_count


class BuildInfo:
    pass
