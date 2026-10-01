from dataclasses import dataclass
from enum import Enum, auto
from typing import Any

import pyarrow as pa
from pyarrow.types import is_decimal128
from tableauhyperapi import (
    Connection,
    CreateMode,
    HyperProcess,
    Inserter,
    Nullability,
    SqlType,
    TableDefinition,
    TableName,
    Telemetry,
)


def add_batch(batch: pa.RecordBatch, hyper_file: Any):
    pass


def translate_field(arrow_field: pa.Field):
    _name = arrow_field.name
    _nullability = (
        Nullability.NULLABLE if arrow_field.nullable else Nullability.NOT_NULLABLE
    )
    if pa.types.is_decimal128(arrow_field.type):
        if arrow_field.type.precision > 18:
            return TableDefinition.Column(
                name=_name, type=SqlType.float(), nullability=_nullability
            )


def define_tableau_schema(
    arrow_schema: pa.Schema, datasource_name: str
) -> TableDefinition:

    table_def = TableDefinition(TableName(datasource_name, "Extract"))
    return table_def
