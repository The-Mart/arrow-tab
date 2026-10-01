import pyarrow as pa
from tableauhyperapi import (
    Connection,
    CreateMode,
    HyperProcess,
    SchemaName,
    Inserter,
    Nullability,
    SqlType,
    TableDefinition,
    TableName,
    Telemetry,
)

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
        return TableDefinition.Column(
            name=_name,
            type=SqlType.numeric(arrow_field.type.precision, arrow_field.type.scale),
        )
    if pa.types.is_date(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.date()
        )
    if pa.types.is_time(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.time()
        )
    if pa.types.is_timestamp(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.timestamp()
        )
    if pa.types.is_string(arrow_field.type) or pa.types.is_large_string(
        arrow_field.type
    ):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.text()
        )
    if pa.types.is_float32(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.float()
        )
    if pa.types.is_float64(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.double()
        )
    if pa.types.is_int16(arrow_field.type) or pa.types.is_uint16(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.small_int()
        )
    if pa.types.is_int32(arrow_field.type) or pa.types.is_uint32(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.int()
        )
    if pa.types.is_int64(arrow_field.type) or pa.types.is_uint64(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.big_int()
        )
    if pa.types.is_boolean(arrow_field.type):
        return TableDefinition.Column(
            name=_name, nullability=_nullability, type=SqlType.bool()
        )
    return TableDefinition.Column(
        name=_name, nullability=_nullability, type=SqlType.text()
    )


def define_tableau_schema(
    arrow_schema: pa.Schema,
    datasource_name: str,
) -> TableDefinition:
    columns = [translate_field(field) for field in arrow_schema]
    table_def = TableDefinition(TableName(datasource_name, "Extract"), columns)
    return table_def


def build_hyper_database(reader: pa.RecordBatchReader, datasource_name: str):
    with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU) as hyper:
        with Connection(endpoint=hyper.endpoint, database = datasource_name.replace(" ", "_").lower()+".hyper", create_mode=CreateMode.CREATE_AND_REPLACE) as conn:
            conn.catalog.create_schema_if_not_exists(SchemaName(datasource_name,"Schema"))
            conn.catalog.create_table(tab_def:=define_tableau_schema(reader.schema, datasource_name))
            with Inserter(connection=conn, tab_def) as inserter:
                for batch in reader:
                    items = zip(batch.to_pydict().values())
                    pass
