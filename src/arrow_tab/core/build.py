import pyarrow as pa
from tableauhyperapi import (
    Connection,
    CreateMode,
    HyperProcess,
    Inserter,
    SchemaName,
    TableDefinition,
    Telemetry,
)


def build_hyper_database(
    reader: pa.RecordBatchReader,
    table_definition: TableDefinition,
    datasource_name: str,
):
    batch_index = 0
    with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU) as hyper:
        with Connection(endpoint=hyper.endpoint, database = datasource_name.replace(" ", "_").lower()+".hyper", create_mode=CreateMode.CREATE_AND_REPLACE) as conn:
            conn.catalog.create_schema_if_not_exists(SchemaName(datasource_name,"Schema"))
            conn.catalog.create_table(table_definition)
            with Inserter(connection=conn, arg=table_definition) as inserter:
                for batch in reader:
                    inserter.add_rows(zip(*batch.to_pydict().values()))
                    batch_index += 1
