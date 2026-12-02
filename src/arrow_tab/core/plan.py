from typing import NamedTuple

import pyarrow as pa
from tableauhyperapi import Nullability, SqlType, TableDefinition, TableName


class TypeMap(NamedTuple):
    tableau_schema: SqlType
    pyarrow_type: pa.DataType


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
    if pa.types.is_decimal128(t):
        if t.precision > 18:
            return TypeMap(SqlType.double(), pa.float64())
        return TypeMap(SqlType.numeric(t.precision, t.scale), t)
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
) -> tuple[TableDefinition, pa.Schema]:
    """Return the Hyper table definition and the Arrow schema to cast batches to."""
    tableau_fields: list[TableDefinition.Column] = []
    target_fields: list[pa.Field] = []
    for field in arrow_schema:
        type_map = resolve_type(field.type)
        nullability = (
            Nullability.NULLABLE if field.nullable else Nullability.NOT_NULLABLE
        )
        tableau_fields.append(
            TableDefinition.Column(field.name, type_map.tableau_schema, nullability)
        )
        target_fields.append(
            pa.field(field.name, type_map.pyarrow_type, field.nullable)
        )
    return (
        TableDefinition(TableName("Extract", "Extract"), tableau_fields),
        pa.schema(target_fields),
    )
