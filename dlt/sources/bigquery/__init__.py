"""Reads BigQuery tables and query results as arrow tables via the BigQuery Storage Read API."""

from typing import Any, Dict, Iterator, List, Optional, Sequence

import dlt
from dlt.common.schema.typing import TColumnNames, TWriteDispositionConfig
from dlt.extract import DltResource
from dlt.sources.bigquery.helpers import (
    TBigQueryCredentials,
    create_clients,
    format_literal,
    get_cursor_query_parameter,
    get_field_types,
    get_incremental_filter,
    get_query_field_types,
    get_query_parameter,
    get_table_ref,
    read_table_arrow,
    run_query_job,
)

__all__ = ["bigquery_source", "bigquery_table", "bigquery_query", "bigquery_resource"]


@dlt.source(name="bigquery")
def bigquery_source(
    dataset: str = dlt.config.value,
    table_names: Optional[List[str]] = None,
    project_id: Optional[str] = None,
    credentials: TBigQueryCredentials = dlt.secrets.value,
    location: Optional[str] = None,
    billing_project_id: Optional[str] = None,
    chunk_size: int = 50_000,
) -> List[DltResource]:
    """Reads tables of a BigQuery dataset, one resource per table.

    Args:
        dataset (str): Name of the dataset to read.
        table_names (List[str], optional): Tables to read. Defaults to all tables of the dataset.
            Views cannot be read with the Storage Read API, use `bigquery_query` for them.
        project_id (str, optional): Project of the dataset. Defaults to the credentials project.
        credentials (TBigQueryCredentials): GCP credentials.
        location (str, optional): Location of the dataset.
        billing_project_id (str, optional): Project billed for read sessions. Defaults to
            the credentials project.
        chunk_size (int): Number of rows in an arrow table yielded by a resource.

    Returns:
        List[DltResource]: A resource per table, named after the table. Use `apply_hints` to set
            incremental cursors, primary keys and write dispositions.
    """
    client, _ = create_clients(credentials, location, billing_project_id)
    dataset_ref = f"{project_id or credentials.project_id}.{dataset}"
    if table_names is None:
        table_names = [
            t.table_id for t in client.list_tables(dataset_ref) if t.table_type == "TABLE"
        ]
    return [
        bigquery_table(
            table=f"{dataset_ref}.{table_name}",
            credentials=credentials,
            location=location,
            billing_project_id=billing_project_id,
            chunk_size=chunk_size,
        ).with_name(table_name)
        for table_name in table_names
    ]


@dlt.resource(standalone=True)
def bigquery_table(
    table: str = dlt.config.value,
    credentials: TBigQueryCredentials = dlt.secrets.value,
    selected_fields: Optional[Sequence[str]] = None,
    row_restriction: Optional[str] = None,
    incremental: Optional[dlt.sources.incremental[Any]] = None,
    location: Optional[str] = None,
    billing_project_id: Optional[str] = None,
    chunk_size: int = 50_000,
) -> Iterator[Any]:
    """Reads a BigQuery table with the Storage Read API. No query job is run.

    Args:
        table (str): Table id `project.dataset.table` or `dataset.table`.
        credentials (TBigQueryCredentials): GCP credentials.
        selected_fields (Sequence[str], optional): Columns to read. Defaults to all columns.
        row_restriction (str, optional): GoogleSQL filter, ie. `country = 'VN'`.
        incremental (dlt.sources.incremental, optional): Incremental cursor on a top level
            column. Its range is added to the row restriction.
        location (str, optional): Location of the table.
        billing_project_id (str, optional): Project billed for the read session.
        chunk_size (int): Number of rows in a yielded arrow table.

    Yields:
        pyarrow.Table: Rows of the table.
    """
    client, read_client = create_clients(credentials, location, billing_project_id)
    table_ref = get_table_ref(table, credentials.project_id)
    restrictions = [f"({row_restriction})"] if row_restriction else []
    if incremental is not None:
        field_types = get_field_types(client.get_table(table_ref).schema)
        incremental_filter = get_incremental_filter(incremental, field_types, format_literal)
        if incremental_filter:
            restrictions.append(f"({incremental_filter})")
    yield from read_table_arrow(
        read_client,
        table_ref,
        billing_project_id or credentials.project_id,
        selected_fields=selected_fields,
        row_restriction=" AND ".join(restrictions) or None,
        chunk_size=chunk_size,
    )


@dlt.resource(standalone=True)
def bigquery_query(
    query: str = dlt.config.value,
    credentials: TBigQueryCredentials = dlt.secrets.value,
    query_parameters: Optional[Dict[str, Any]] = None,
    incremental: Optional[dlt.sources.incremental[Any]] = None,
    location: Optional[str] = None,
    billing_project_id: Optional[str] = None,
    chunk_size: int = 50_000,
) -> Iterator[Any]:
    """Runs a query job and reads its results with the Storage Read API.

    Args:
        query (str): GoogleSQL query. Use `@name` placeholders for `query_parameters`.
        credentials (TBigQueryCredentials): GCP credentials.
        query_parameters (Dict[str, Any], optional): Values of named query parameters.
        incremental (dlt.sources.incremental, optional): Incremental cursor on a column of the
            result. The query is wrapped in a `SELECT` filtered by the cursor range.
        location (str, optional): Location of the query job.
        billing_project_id (str, optional): Project that runs the query job.
        chunk_size (int): Number of rows in a yielded arrow table.

    Yields:
        pyarrow.Table: Rows of the query result.
    """
    client, read_client = create_clients(credentials, location, billing_project_id)
    parameters = [get_query_parameter(k, v) for k, v in (query_parameters or {}).items()]
    if incremental is not None:
        field_types = get_query_field_types(client, query, parameters)
        cursor_parameters: List[Any] = []

        def add_cursor_parameter(value: Any, field_type: str) -> str:
            name = f"_dlt_incremental_{len(cursor_parameters)}"
            cursor_parameters.append(get_cursor_query_parameter(name, value, field_type))
            return f"@{name}"

        incremental_filter = get_incremental_filter(incremental, field_types, add_cursor_parameter)
        if incremental_filter:
            query = f"SELECT * FROM ({query}) WHERE {incremental_filter}"
            parameters.extend(cursor_parameters)
    destination = run_query_job(client, query, parameters)
    yield from read_table_arrow(
        read_client,
        destination,
        billing_project_id or credentials.project_id,
        chunk_size=chunk_size,
    )


def bigquery_resource(
    table_or_query: str,
    name: Optional[str] = None,
    primary_key: Optional[TColumnNames] = None,
    write_disposition: Optional[TWriteDispositionConfig] = None,
    **kwargs: Any,
) -> DltResource:
    """Creates a `bigquery_query` resource for a query or a `bigquery_table` resource otherwise.

    Args:
        table_or_query (str): Table id or a query starting with `SELECT` or `WITH`.
        name (str, optional): Name of the resource and the destination table. Defaults to
            the table name or `query` for queries.
        primary_key (TColumnNames, optional): Primary key of the resource.
        write_disposition (TWriteDispositionConfig, optional): Write disposition.
        **kwargs (Any): Passed to `bigquery_table` or `bigquery_query`.

    Returns:
        DltResource: The resource.
    """
    is_query = table_or_query.lstrip().split(None, 1)[0].upper() in ("SELECT", "WITH")
    if is_query:
        resource = bigquery_query(query=table_or_query, **kwargs)
        default_name = "query"
    else:
        resource = bigquery_table(table=table_or_query, **kwargs)
        default_name = table_or_query.rsplit(".", 1)[-1]
    resource = resource.with_name(name or default_name)
    hints: Dict[str, Any] = {}
    if primary_key is not None:
        hints["primary_key"] = primary_key
    if write_disposition is not None:
        hints["write_disposition"] = write_disposition
    if hints:
        resource.apply_hints(**hints)
    return resource
