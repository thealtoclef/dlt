import datetime  # noqa: I251
import math
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
    cast,
)

import dlt
from dlt.common import Decimal
from dlt.common.configuration.specs import GcpOAuthCredentials, GcpServiceAccountCredentials
from dlt.common.data_writers.escape import escape_bigquery_identifier, escape_bigquery_literal
from dlt.common.exceptions import MissingDependencyException
from dlt.common.time import ensure_date, ensure_datetime, ensure_datetime_in_tz

try:
    from google.cloud import bigquery
    from google.cloud.bigquery_storage import BigQueryReadClient, types as bqstorage_types
except ModuleNotFoundError:
    raise MissingDependencyException(
        "BigQuery source", ["google-cloud-bigquery", "google-cloud-bigquery-storage"]
    )

if TYPE_CHECKING:
    from dlt.common.libs.pyarrow import pyarrow as pa


TBigQueryCredentials = Union[GcpServiceAccountCredentials, GcpOAuthCredentials]

INCREMENTAL_START_OPERATORS = {
    ("max", "closed"): ">=",
    ("max", "open"): ">",
    ("min", "closed"): "<=",
    ("min", "open"): "<",
}
INCREMENTAL_END_OPERATORS = {
    ("max", "closed"): "<=",
    ("max", "open"): "<",
    ("min", "closed"): ">=",
    ("min", "open"): ">",
}
QUERY_PARAMETER_TYPES = {
    "TIMESTAMP": "TIMESTAMP",
    "DATETIME": "DATETIME",
    "DATE": "DATE",
    "NUMERIC": "NUMERIC",
    "BIGNUMERIC": "BIGNUMERIC",
    "INTEGER": "INT64",
    "INT64": "INT64",
    "FLOAT": "FLOAT64",
    "FLOAT64": "FLOAT64",
    "BOOLEAN": "BOOL",
    "BOOL": "BOOL",
    "STRING": "STRING",
}


def create_clients(
    credentials: TBigQueryCredentials, location: Optional[str], billing_project_id: Optional[str]
) -> Tuple[bigquery.Client, BigQueryReadClient]:
    """Creates the BigQuery and Storage Read API clients sharing the same credentials."""
    native_credentials = credentials.to_native_credentials()
    client = bigquery.Client(
        project=billing_project_id or credentials.project_id,
        credentials=native_credentials,
        location=location,
    )
    return client, BigQueryReadClient(credentials=native_credentials)


def read_table_arrow(
    read_client: BigQueryReadClient,
    table: bigquery.TableReference,
    billing_project_id: str,
    selected_fields: Optional[Sequence[str]] = None,
    row_restriction: Optional[str] = None,
    chunk_size: int = 50_000,
) -> Iterator["pa.Table"]:
    """Reads a table with the Storage Read API and yields arrow tables of about `chunk_size` rows."""
    from dlt.common.libs.pyarrow import pyarrow as pa

    read_options = bqstorage_types.ReadSession.TableReadOptions(  # type: ignore[attr-defined]
        selected_fields=list(selected_fields or []),
        row_restriction=row_restriction or "",
    )
    session = read_client.create_read_session(
        parent=f"projects/{billing_project_id}",
        read_session=bqstorage_types.ReadSession(  # type: ignore[attr-defined]
            table=table.to_bqstorage(),
            data_format=bqstorage_types.DataFormat.ARROW,  # type: ignore[attr-defined]
            read_options=read_options,
        ),
        # a single stream keeps the order of rows, streams are read one by one anyway
        max_stream_count=1,
    )
    batches: List[pa.RecordBatch] = []
    rows = 0
    for stream in session.streams:
        for page in read_client.read_rows(stream.name).rows(session).pages:
            batch = page.to_arrow()
            batches.append(batch)
            rows += batch.num_rows
            if rows >= chunk_size:
                yield pa.Table.from_batches(batches)
                batches, rows = [], 0
    if rows:
        yield pa.Table.from_batches(batches)


def get_incremental_filter(
    incremental: Optional[dlt.sources.incremental[Any]],
    field_types: Dict[str, str],
    format_value: Callable[[Any, str], str],
) -> Optional[str]:
    """Renders the range of `incremental` as a GoogleSQL condition on its cursor column.

    Only `max` and `min` last value functions are pushed down to BigQuery, `incremental` filters
    the rows it receives as well.

    Args:
        incremental: The incremental, `None` if the resource has none.
        field_types: BigQuery types of the top level fields, keyed by lowercase name.
        format_value: Renders a cursor value of the given BigQuery type in the condition.

    Returns:
        The condition or `None` if nothing can be pushed down.
    """
    if incremental is None or incremental.last_value_func not in (max, min):
        return None
    field_type = field_types.get(incremental.cursor_path.lower())
    if field_type is None:
        raise ValueError(
            f"Incremental cursor `{incremental.cursor_path}` is not a top level column. Columns:"
            f" {sorted(field_types)}"
        )
    column = escape_bigquery_identifier(incremental.cursor_path)
    func = "max" if incremental.last_value_func is max else "min"
    conditions: List[str] = []
    if incremental.last_value is not None:
        op = INCREMENTAL_START_OPERATORS[(func, incremental.range_start)]
        conditions.append(f"{column} {op} {format_value(incremental.last_value, field_type)}")
        if incremental.end_value is not None:
            op = INCREMENTAL_END_OPERATORS[(func, incremental.range_end)]
            conditions.append(f"{column} {op} {format_value(incremental.end_value, field_type)}")
    condition = " AND ".join(conditions)
    if condition and incremental.on_cursor_value_missing == "include":
        condition = f"({condition}) OR {column} IS NULL"
    elif incremental.on_cursor_value_missing == "exclude":
        condition = (
            f"({condition}) AND {column} IS NOT NULL" if condition else f"{column} IS NOT NULL"
        )
    return condition or None


def coerce_cursor_value(value: Any, field_type: str) -> Any:
    """Converts a cursor value to the python type of a BigQuery field of `field_type`.

    Raises:
        ValueError: If `field_type` cannot be a cursor.
    """
    field_type = field_type.upper()
    if field_type == "TIMESTAMP":
        return ensure_datetime_in_tz(value, datetime.timezone.utc)
    if field_type == "DATETIME":
        value = ensure_datetime(value)
        if value.tzinfo is not None:
            value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return value
    if field_type == "DATE":
        return ensure_date(value, datetime.timezone.utc)
    if field_type in ("NUMERIC", "BIGNUMERIC"):
        return value if isinstance(value, Decimal) else Decimal(str(value))
    if field_type in ("INTEGER", "INT64"):
        return int(value)
    if field_type in ("FLOAT", "FLOAT64"):
        return float(value)
    if field_type in ("BOOLEAN", "BOOL"):
        return bool(value)
    if field_type == "STRING":
        return str(value)
    raise ValueError(f"BigQuery type `{field_type}` cannot be an incremental cursor")


def format_literal(value: Any, field_type: str) -> str:
    """Formats `value` as a GoogleSQL literal of the BigQuery `field_type`."""
    value = coerce_cursor_value(value, field_type)
    field_type = field_type.upper()
    if field_type in ("TIMESTAMP", "DATETIME", "DATE"):
        return f"{field_type} '{value.isoformat()}'"
    if field_type in ("NUMERIC", "BIGNUMERIC"):
        return f"{field_type} '{value}'"
    if isinstance(value, float) and not math.isfinite(value):
        return f"CAST('{value}' AS FLOAT64)"
    return cast(str, escape_bigquery_literal(value))


def get_cursor_query_parameter(
    name: str, value: Any, field_type: str
) -> bigquery.ScalarQueryParameter:
    """Creates a query parameter holding a cursor value of a field of `field_type`."""
    return bigquery.ScalarQueryParameter(
        name, QUERY_PARAMETER_TYPES[field_type.upper()], coerce_cursor_value(value, field_type)
    )


def get_query_parameter(name: str, value: Any) -> bigquery.ScalarQueryParameter:
    """Creates a query parameter with the BigQuery type matching the python type of `value`."""
    if isinstance(value, bool):
        type_ = "BOOL"
    elif isinstance(value, int):
        type_ = "INT64"
    elif isinstance(value, float):
        type_ = "FLOAT64"
    elif isinstance(value, Decimal):
        type_ = "BIGNUMERIC"
    elif isinstance(value, datetime.datetime):
        type_ = "TIMESTAMP" if value.tzinfo is not None else "DATETIME"
    elif isinstance(value, datetime.date):
        type_ = "DATE"
    else:
        type_ = "STRING"
    return bigquery.ScalarQueryParameter(name, type_, value)


def get_table_ref(table: str, default_project: str) -> bigquery.TableReference:
    return bigquery.TableReference.from_string(table, default_project=default_project)


def run_query_job(
    client: bigquery.Client, query: str, parameters: List[bigquery.ScalarQueryParameter]
) -> bigquery.TableReference:
    """Runs a query job and returns the table that holds its results."""
    job = client.query(query, job_config=bigquery.QueryJobConfig(query_parameters=parameters))
    job.result()
    return cast(bigquery.TableReference, job.destination)


def get_query_field_types(
    client: bigquery.Client, query: str, parameters: List[bigquery.ScalarQueryParameter]
) -> Dict[str, str]:
    """Returns BigQuery types of the top level fields of the query result, with a dry run."""
    job = client.query(
        query,
        job_config=bigquery.QueryJobConfig(query_parameters=parameters, dry_run=True),
    )
    return get_field_types(job.schema)


def get_field_types(schema: Sequence[bigquery.SchemaField]) -> Dict[str, str]:
    """Returns BigQuery types of the top level fields of `schema`, keyed by lowercase name."""
    return {field.name.lower(): field.field_type for field in schema}
