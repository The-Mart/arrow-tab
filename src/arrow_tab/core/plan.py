from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import pyarrow as pa
from tableauhyperapi import Nullability, SqlType, TableDefinition, TableName

if TYPE_CHECKING:
    # Imported only for type hints: pipeline.py imports this module at runtime,
    # so a runtime import here would be circular.
    from arrow_tab.core.pipeline import ArrowTabPipeline


class TypeMap(NamedTuple):
    tableau_type: SqlType
    pyarrow_type: pa.DataType

@dataclass
class SchemaMap:
    tableau_table_definition: TableDefinition
    arrow_schema: pa.Schema

    def __iter__(self):
        yield from zip(self.tableau_table_definition.columns, self.arrow_schema)


def resolve_type(t: pa.DataType) -> TypeMap:
    """Map an Arrow type to (Hyper column type, Arrow type the data is cast to before COPY).

    Hyper only has signed integers, so each unsigned type is widened to the next
    signed type that holds its full range. uint64 has no wider Hyper integer: it maps
    to BIGINT and the (safe) cast raises if a value exceeds 2**63 - 1.
    """
    if pa.types.is_int8(t) or pa.types.is_uint8(t) or pa.types.is_int16(t):
        return TypeMap(SqlType.small_int(), pa.int16())
    if pa.types.is_uint16(t) or pa.types.is_int32(t):
        return TypeMap(SqlType.int(), pa.int32())
    if pa.types.is_uint32(t) or pa.types.is_int64(t) or pa.types.is_uint64(t):
        return TypeMap(SqlType.big_int(), pa.int64())
    if pa.types.is_decimal(t):
        # Covers decimal32/64/128/256. Precision above 18 does not fit Hyper's
        # NUMERIC, so it becomes DOUBLE; the rest is cast to decimal128, the
        # width Hyper's Arrow reader expects.
        if t.precision > 18:
            return TypeMap(SqlType.double(), pa.float64())
        return TypeMap(
            SqlType.numeric(t.precision, t.scale), pa.decimal128(t.precision, t.scale)
        )
    if pa.types.is_float32(t):
        return TypeMap(SqlType.float(), t)
    if pa.types.is_float64(t):
        return TypeMap(SqlType.double(), t)
    if pa.types.is_boolean(t):
        return TypeMap(SqlType.bool(), t)
    if pa.types.is_date(t):
        return TypeMap(SqlType.date(), pa.date32())
    if pa.types.is_time(t):
        return TypeMap(SqlType.time(), pa.time64("us"))
    if pa.types.is_timestamp(t):
        # Hyper's resolution is microseconds.
        if t.tz is not None:
            return TypeMap(SqlType.timestamp_tz(), pa.timestamp("us", tz=t.tz))
        return TypeMap(SqlType.timestamp(), pa.timestamp("us"))
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        # Hyper's Arrow reader does not accept LargeUtf8.
        return TypeMap(SqlType.text(), pa.string())
    # Fallback: store as text. Nested types (list, struct, ...) cannot be cast
    # to string and will raise at build time.
    return TypeMap(SqlType.text(), pa.string())


def define_tableau_schema(
    arrow_schema: pa.Schema,
) -> SchemaMap:
    """Return the Hyper table definition and the Arrow schema to cast batches to."""
    tableau_fields: list[TableDefinition.Column] = []
    target_fields: list[pa.Field] = []
    for field in arrow_schema:
        type_map = resolve_type(field.type)
        nullability = (
            Nullability.NULLABLE if field.nullable else Nullability.NOT_NULLABLE
        )
        tableau_fields.append(
            TableDefinition.Column(field.name, type_map.tableau_type, nullability)
        )
        target_fields.append(
            pa.field(field.name, type_map.pyarrow_type, field.nullable)
        )
    return SchemaMap(
        TableDefinition(TableName("Extract", "Extract"), tableau_fields),
        pa.schema(target_fields),
    )


@dataclass(frozen=True)
class PlanInfo:
    datasource_name: str
    pipeline: ArrowTabPipeline
    schema_map: SchemaMap | None
    start_time: datetime
    end_time: datetime
    was_succesful: bool
    plan_path: Path
    error: str | None = None

    @property
    def pipeline_name(self):
        return self.pipeline.pipeline_name

    @property
    def pipeline_dir(self):
        return self.pipeline.pipelines_dir

    def to_dict(self) -> dict[str, Any]:
        columns = []
        if self.schema_map is not None:
            source_schema = self.pipeline.arrow_reader.schema
            for (column, target_field), source_field in zip(
                self.schema_map, source_schema
            ):
                columns.append(
                    {
                        "name": target_field.name,
                        "source_arrow_type": str(source_field.type),
                        "cast_arrow_type": str(target_field.type),
                        "tableau_type": str(column.type),
                        "nullable": target_field.nullable,
                    }
                )
        return {
            "step": "plan",
            "pipeline_name": self.pipeline_name,
            "datasource_name": self.datasource_name,
            "was_succesful": self.was_succesful,
            "start_time": self.start_time.isoformat(),
            "end_time": self.end_time.isoformat(),
            "duration_seconds": (self.end_time - self.start_time).total_seconds(),
            "columns": columns,
            "error": self.error,
        }

    def __str__(self):
        header = (
            f"The PLAN of the {self.pipeline_name} pipeline "
            f"for the {self.datasource_name} datasource "
        )
        # schema_map is None when planning failed, so only count types on success.
        if self.was_succesful and self.schema_map is not None:
            outcome = (
                f"was completed SUCCESSFULLY, mapping "
                f"{len(self.schema_map.arrow_schema)} Arrow types to Tableau data types."
            )
        else:
            outcome = f"was completed with ERRORS: {self.error}"
        return (
            header
            + outcome
            + "\n"
            + f"For more details, look at the stored PLAN INFO in: {self.plan_path}"
        )
