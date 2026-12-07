import datetime as dt
import decimal
import sys
from pathlib import Path

import pyarrow as pa
from tableauhyperapi import Connection, HyperProcess, Telemetry

from arrow_tab.core.build import build_hyper_database
from arrow_tab.core.plan import define_tableau_schema

out = Path(sys.argv[1])
data = pa.table(
    {
        "i8": pa.array([-1, None], pa.int8()),
        "u8": pa.array([255, 1], pa.uint8()),
        "u16": pa.array([65535, 0], pa.uint16()),
        "u32": pa.array([4294967295, 0], pa.uint32()),
        "u64": pa.array([2**63 - 1, 0], pa.uint64()),
        "d_small": pa.array([decimal.Decimal("12.34"), None], pa.decimal128(10, 2)),
        "d_big": pa.array([decimal.Decimal("1.5"), None], pa.decimal128(30, 2)),
        "dt64": pa.array([dt.date(2026, 12, 2), None], pa.date64()),
        "t_ns": pa.array([1_000_000_123, None], pa.time64("ns")),
        "ts_ns": pa.array([1_700_000_000_123_456_789, None], pa.timestamp("ns")),
        "ts_tz": pa.array([1_700_000_000_000_000, None], pa.timestamp("us", tz="UTC")),
        "s": pa.array(["a", None]),
        "ls": pa.array(["b", "c"], pa.large_string()),
        "b": pa.array([True, None]),
        "bin": pa.array([b"x", None], pa.binary()),
    }
)
sm = define_tableau_schema(data.schema)
tdef, target = sm.tableau_table_definition, sm.arrow_schema
for c in tdef.columns:
    print(c.name, c.type, c.nullability)
built = build_hyper_database(
    "e2e",
    pa.RecordBatchReader.from_batches(data.schema, data.to_batches()),
    "My Source",
    tdef,
    target,
    hyper_home_dir=out,
    temp_dir=out / "tmp",
    log_dir=out / "logs",
)
print("rows:", built.row_count)
hp = built.hyper_path
with (
    HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU) as h,
    Connection(h.endpoint, hp) as c,
):
    for r in c.execute_list_query('SELECT * FROM "Extract"."Extract"'):
        print(r)
print("tmp left over:", list((out / "tmp").iterdir()))

bad = pa.table({"u64": pa.array([2**64 - 1], pa.uint64())})
sm = define_tableau_schema(bad.schema)
tdef, target = sm.tableau_table_definition, sm.arrow_schema
try:
    build_hyper_database(
        "ovf",
        pa.RecordBatchReader.from_batches(bad.schema, bad.to_batches()),
        "x",
        tdef,
        target,
        hyper_home_dir=out,
        temp_dir=out / "tmp",
        log_dir=out / "logs",
    )
    print("OVERFLOW NOT CAUGHT")
except pa.ArrowInvalid as e:
    print("overflow raised:", e)
