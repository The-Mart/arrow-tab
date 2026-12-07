# arrow-tab

A small tool for publishing Apache Arrow data to Tableau Server / Tableau Cloud as a published datasource.

It runs a three-step pipeline over an Arrow `RecordBatchReader`:

1. **plan** – map the Arrow schema to a Hyper (Tableau) table definition.
2. **build** – stream the batches into a local `.hyper` extract.
3. **publish** – upload the extract with a Personal Access Token (PAT).

Each step returns an info object and writes it as JSON, so you can inspect what happened afterwards.

## Requirements

- Python 3.12+
- `pyarrow`, `tableauhyperapi`, `tableauserverclient` (installed automatically)
- A Tableau Personal Access Token with permission to publish to the target project

## Install

```bash
uv sync            # from a checkout
# or
pip install .
```

## Quick start

```python
import pyarrow as pa
from arrow_tab import ArrowTabPipeline, TableauPatCredentials

table = pa.table({"id": [1, 2, 3], "name": ["a", "b", "c"]})
reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())

pipeline = ArrowTabPipeline(
    pipeline_name="sales_daily",
    datasource_name="Sales Daily",      # optional; defaults to pipeline_name
    reader=reader,
    datasource_project="Finance",       # name, or full path "Parent/Child"
    credentials=TableauPatCredentials(
        server_url="https://10ax.online.tableau.com",
        site_content_url="mysite",
        token_name="my-token",
        token_secret="...",
    ),
)

info = pipeline.run()
print(info)
if not info.was_succesful:
    print(info.error)
```

`run()` stops at the first failing step and returns that step's info. On success it returns a `PublishInfo` (with `datasource_id`).

You can also run the steps one at a time: `pipeline.plan()`, `pipeline.build()`, `pipeline.publish()`.

### Credentials from environment variables

If you omit `credentials`, they are read when publishing:

| Variable | Required | Meaning |
| --- | --- | --- |
| `TABLEAU_SERVER_URL` | yes | e.g. `https://10ax.online.tableau.com` |
| `TABLEAU_SITE` | no | Site content URL (the `<site>` in `/#/site/<site>/`). Empty = default site on Tableau Server. Tableau Cloud always needs it. |
| `TABLEAU_PAT_NAME` | yes | PAT name |
| `TABLEAU_PAT_SECRET` | yes | PAT secret |

Use `TableauPatCredentials.from_env(prefix="OTHER_")` for a different prefix.

### Pipeline options

| Argument | Default | Notes |
| --- | --- | --- |
| `pipelines_dir` | `~/.arrow-tab` | Root for all step output. |
| `override_hyper_logs_path` | `<pipeline dir>/hyper-logs` | Where Hyper writes its logs. |
| `publish_mode` | `"Overwrite"` | `"Overwrite"`, `"CreateNew"` (fails if it exists) or `"Append"` (schema must match). |
| `is_dev` | `False` | Appends a timestamp to the pipeline and datasource names so test runs never touch the real datasource. |

### Output layout

```
<pipelines_dir>/<pipeline_name>/
├── plan/<datasource>.json      # column mapping: source type -> cast type -> Tableau type
├── build/<datasource>.json     # row count, hyper path, timings
├── build/<name>__<pipeline>.hyper
├── publish/<datasource>.json   # project, mode, datasource id
└── hyper-logs/
```

## Type mapping

| Arrow | Hyper |
| --- | --- |
| int8, uint8, int16 | SMALLINT |
| uint16, int32 | INTEGER |
| uint32, int64, uint64 | BIGINT |
| float32 / float64 | FLOAT / DOUBLE |
| decimal, precision ≤ 18 | NUMERIC(p, s) |
| decimal, precision > 18 | DOUBLE (precision loss) |
| bool | BOOL |
| date32 / date64 | DATE |
| time32 / time64 | TIME (microseconds) |
| timestamp (no tz / with tz) | TIMESTAMP / TIMESTAMPTZ (microseconds) |
| string / large_string | TEXT |
| anything else | TEXT (cast to string; see below) |

## Potential issues

- **The reader is single-use.** `build()` consumes the stream, so a pipeline object builds once. Calling `build()` or `run()` again raises (reported in the info's `error`) rather than publishing an empty extract. Create a new pipeline with a fresh reader, or call `publish()` again to retry an upload of the already-built `.hyper` file.
- **Failures don't raise.** Steps catch exceptions, log them, and report them via `was_succesful` / `error`. Always check the returned info (note the spelling: `was_succesful`).
- **Order matters.** `build()` needs a successful `plan()` on the same object, and `publish()` needs a successful `build()`.
- **uint64 overflow.** uint64 maps to BIGINT; any value above 2**63 − 1 makes the build fail.
- **Large decimals lose precision.** Precision above 18 becomes DOUBLE.
- **Sub-microsecond data is truncated.** Nanosecond times and timestamps are cut to microseconds.
- **Nested and binary types are not supported.** list, struct, map, binary etc. fall back to TEXT, but the string cast fails at build time. Flatten or convert those columns first.
- **Disk usage.** The build writes the whole stream to a temporary Arrow file before loading it into Hyper, then keeps the `.hyper` file. Make sure `pipelines_dir` has room for roughly twice your data.
- **Overwrite replaces the datasource** (including its schema) in the target project; use `CreateNew` if that is not what you want. `Append` requires an identical schema.
- **Project lookup.** A bare project name that exists in more than one place raises an "ambiguous" error listing candidates; use the full path (`"Parent/Child"`). Names are case-sensitive.
- **Names and paths.** Datasource and pipeline names are sanitised for file names (characters Windows forbids become `_`), but the original name is what's published. Two names that sanitise identically share files on disk.
- **Hyper process.** The build starts a local Hyper process (telemetry disabled). It needs a supported platform and can fail if `hyperd` can't start or the log directory isn't writable. Check `hyper-logs/`.
- **Tableau Cloud sign-in.** An empty or wrong `site_content_url` is the most common cause of authentication failures on Tableau Cloud. PATs also expire after a period of inactivity and are invalidated when reused concurrently on some setups, so use one PAT per automation.
- **Secrets.** The PAT secret is hidden from `repr`, but keep it in environment variables or a secret manager, not in source control.
- **Upload size.** Large extracts are chunked automatically, but publishing can still time out on slow connections or be limited by server-side size limits.
- **Tests.** `tests/e2e.py` is a manual script (`python tests/e2e.py <output_dir>`) that builds a local `.hyper`; it does not publish and there is no automated test suite yet.

## License

See [LICENSE](LICENSE).
