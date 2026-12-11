"""Runs reverse ETL jobs declared in `meta.reverse_etl` blocks of dbt models.

A block on a model describes how to copy the model into a table of a dlt destination:

    models:
      - name: mart_orders
        config:
          meta:
            reverse_etl:
              - destination: postgres
                write_disposition: {disposition: merge, strategy: upsert}
                primary_key: [order_id]
                incremental: {cursor_path: updated_at}

The model is read from the warehouse of the dbt project by a model reader, `sql_database` (any
SQLAlchemy database) by default. Run the jobs with `python -m dlt.helpers.dbt.reverse_etl` after
`dbt build`.
"""

import argparse
import dataclasses
import functools
import inspect
import os
import sys
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
    cast,
)

import yaml

import dlt
from dlt.common import logger
from dlt.common.data_writers.escape import escape_bigquery_identifier
from dlt.common.destination import LOADER_FILE_FORMATS, Destination, TLoaderFileFormat
from dlt.common.exceptions import DltException, MissingDependencyException
from dlt.common.json import json
from dlt.common.pipeline import LoadInfo
from dlt.common.schema.typing import (
    REPLACE_STRATEGIES,
    WRITE_DISPOSITIONS,
    TLoaderReplaceStrategy,
    TWriteDispositionConfig,
)
from dlt.extract import DltResource


TModelReader = Callable[
    ["ReverseEtlJob", Optional[str], Optional[dlt.sources.incremental[Any]]], DltResource
]
"""Creates a resource that reads the model of a job, filtered by a SQL condition and an
incremental cursor. Both are `None` when not used."""

REVERSE_ETL_META_KEY = "reverse_etl"
TABLE_MATERIALIZATIONS = ("table", "incremental", "snapshot", "seed")


class ReverseEtlException(DltException):
    pass


class ReverseEtlSpecError(ReverseEtlException, ValueError):
    def __init__(self, model_name: str, msg: str) -> None:
        self.model_name = model_name
        super().__init__(f"Invalid `meta.{REVERSE_ETL_META_KEY}` of model `{model_name}`: {msg}")


@dataclasses.dataclass(frozen=True)
class ReverseEtlSpec:
    """A single `meta.reverse_etl` block."""

    destination: str
    """Destination name or reference, ie. `postgres` or a named destination from the config."""
    write_disposition: TWriteDispositionConfig = "replace"
    primary_key: List[str] = dataclasses.field(default_factory=list)
    replace_strategy: TLoaderReplaceStrategy = "staging-optimized"
    """Replace strategy of the destination, used when the table is replaced."""
    incremental: Optional[Dict[str, Any]] = None
    """Arguments of `dlt.sources.incremental`, ie. `{"cursor_path": "updated_at"}`."""
    row_filter: Optional[str] = None
    """SQL condition on the model in the warehouse dialect, rendered with Jinja when it has
    variables. Ignored by a full refresh."""
    columns: Optional[List[str]] = None
    """Columns to copy. Defaults to all columns."""
    dataset_name: Optional[str] = None
    """Destination dataset. Defaults to the schema of the model."""
    table_name: Optional[str] = None
    """Destination table. Defaults to the alias of the model."""
    loader_file_format: Optional[TLoaderFileFormat] = None
    """Defaults to the preferred file format of the destination."""
    adapter_args: Dict[str, Any] = dataclasses.field(default_factory=dict)
    """Arguments of the adapter of the destination, ie. `doris_adapter`."""
    engine: Optional[str] = None
    """Runner of the job, ie. `dlt` or `airflow`. Not interpreted by dlt, use it to select jobs."""
    engine_args: Dict[str, Any] = dataclasses.field(default_factory=dict)
    """Arguments of the runner of the job, ie. the schedule of a DAG. Not used by dlt."""


@dataclasses.dataclass(frozen=True)
class ReverseEtlJob:
    """A reverse ETL job: a dbt model and a spec of how to copy it."""

    model_name: str
    unique_id: str
    database: str
    schema: str
    identifier: str
    """Alias of the model, the name of its table or view in the warehouse."""
    materialized: str
    spec: ReverseEtlSpec

    @property
    def relation(self) -> str:
        return f"{self.database}.{self.schema}.{self.identifier}"

    @property
    def dataset_name(self) -> str:
        return self.spec.dataset_name or self.schema

    @property
    def table_name(self) -> str:
        return self.spec.table_name or self.identifier

    @property
    def pipeline_name(self) -> str:
        return f"reverse_etl__{self.spec.destination}__{self.dataset_name}__{self.table_name}"

    @property
    def is_table(self) -> bool:
        """True if the model is materialized as a table, not as a view."""
        return self.materialized in TABLE_MATERIALIZATIONS

    def get_write_disposition(self, full_refresh: bool = False) -> TWriteDispositionConfig:
        """Returns `replace` for a full refresh, otherwise the write disposition of the spec."""
        return "replace" if full_refresh else self.spec.write_disposition

    def get_replace_strategy(self, full_refresh: bool = False) -> Optional[TLoaderReplaceStrategy]:
        """Returns the replace strategy if the table is replaced, `None` otherwise."""
        if get_disposition(self.get_write_disposition(full_refresh)) != "replace":
            return None
        return self.spec.replace_strategy

    def get_row_filter(
        self, template_vars: Optional[Dict[str, Any]] = None, full_refresh: bool = False
    ) -> Optional[str]:
        """Returns the rendered `row_filter`, `None` for a full refresh or without a filter."""
        if full_refresh or not self.spec.row_filter:
            return None
        return render_template(self.spec.row_filter, template_vars or {})

    def get_incremental(self, full_refresh: bool = False) -> Optional[dlt.sources.incremental[Any]]:
        """Returns the incremental cursor of the job, `None` for a full refresh or without one."""
        if full_refresh or not self.spec.incremental:
            return None
        return dlt.sources.incremental(**self.spec.incremental)

    def get_plan(
        self, template_vars: Optional[Dict[str, Any]] = None, full_refresh: bool = False
    ) -> Dict[str, Any]:
        """Describes what the job does without connecting to any system."""
        return {
            "model": self.unique_id,
            "source": self.relation,
            "row_filter": self.get_row_filter(template_vars, full_refresh),
            "incremental": None if full_refresh else self.spec.incremental,
            "destination": self.spec.destination,
            "dataset_name": self.dataset_name,
            "table_name": self.table_name,
            "pipeline_name": self.pipeline_name,
            "write_disposition": self.get_write_disposition(full_refresh),
            "replace_strategy": self.get_replace_strategy(full_refresh),
            "primary_key": self.spec.primary_key,
            "loader_file_format": self.spec.loader_file_format,
            "adapter_args": self.spec.adapter_args,
        }

    def create_resource(
        self,
        reader: Union[str, TModelReader] = "sql_database",
        template_vars: Optional[Dict[str, Any]] = None,
        full_refresh: bool = False,
    ) -> DltResource:
        """Creates a resource that reads the model, with the hints of the destination table.

        Args:
            reader (Union[str, TModelReader]): A model reader or the name of a built-in one:
                `sql_database` or `bigquery`.
            template_vars (Dict[str, Any], optional): Variables of `row_filter`.
            full_refresh (bool): Read the whole model and replace the destination table.

        Returns:
            DltResource: The resource named after the destination table.

        Raises:
            ReverseEtlSpecError: If `adapter_args` are set and the destination has no adapter
                with these arguments.
        """
        read_model = get_model_reader(reader)
        resource = read_model(
            self,
            self.get_row_filter(template_vars, full_refresh),
            self.get_incremental(full_refresh),
        ).with_name(self.table_name)
        resource.apply_hints(
            write_disposition=self.get_write_disposition(full_refresh),
            primary_key=self.spec.primary_key or None,
        )
        if not self.spec.adapter_args:
            return resource
        adapter = self._get_adapter()
        try:
            return adapter(resource, **self.spec.adapter_args)  # type: ignore[no-any-return]
        except (TypeError, ValueError) as ex:
            raise ReverseEtlSpecError(self.model_name, f"`adapter_args`: {ex}") from ex

    def _get_adapter(self) -> Callable[..., Any]:
        from dlt.destinations import adapters

        destination_type = Destination.from_reference(self.spec.destination).destination_type
        adapter_name = f"{destination_type.rsplit('.', 1)[-1]}_adapter"
        adapter = getattr(adapters, adapter_name, None)
        if adapter is None:
            raise ReverseEtlSpecError(
                self.model_name,
                f"`adapter_args` are set, the destination `{self.spec.destination}` has no adapter",
            )
        unknown = set(self.spec.adapter_args) - set(list(inspect.signature(adapter).parameters)[1:])
        if unknown:
            raise ReverseEtlSpecError(
                self.model_name, f"unknown `adapter_args` {sorted(unknown)} of `{adapter_name}`"
            )
        return cast(Callable[..., Any], adapter)


def read_model_with_sql_database(
    job: ReverseEtlJob,
    row_filter: Optional[str],
    incremental: Optional[dlt.sources.incremental[Any]],
) -> DltResource:
    """Reads the model with the `sql_table` resource of the `sql_database` source.

    Credentials are resolved from `sources.sql_database.credentials`, they select the database
    of the dbt project. The model is read from `job.schema` with the `pyarrow` backend.
    """
    from dlt.sources.sql_database import sql_table

    return sql_table(
        table=job.identifier,
        schema=job.schema,
        included_columns=job.spec.columns,
        incremental=incremental,
        backend="pyarrow",
        query_adapter_callback=(
            functools.partial(_add_row_filter, row_filter) if row_filter else None
        ),
    )


def read_model_with_bigquery(
    job: ReverseEtlJob,
    row_filter: Optional[str],
    incremental: Optional[dlt.sources.incremental[Any]],
) -> DltResource:
    """Reads the model with the BigQuery Storage Read API of the `bigquery` source.

    Credentials are resolved from `sources.bigquery.credentials`. Tables are read without a
    query job, views with a query job.
    """
    from dlt.sources.bigquery import bigquery_query, bigquery_table

    if job.is_table:
        return bigquery_table(
            table=job.relation,
            selected_fields=job.spec.columns,
            row_restriction=row_filter,
            incremental=incremental,
        )
    columns = ", ".join(map(escape_bigquery_identifier, job.spec.columns or [])) or "*"
    query = f"SELECT {columns} FROM {escape_bigquery_identifier(job.relation)}"
    if row_filter:
        query += f" WHERE {row_filter}"
    return bigquery_query(query=query, incremental=incremental)


MODEL_READERS: Dict[str, TModelReader] = {
    "sql_database": read_model_with_sql_database,
    "bigquery": read_model_with_bigquery,
}


def get_model_reader(reader: Union[str, TModelReader]) -> TModelReader:
    """Returns `reader` or the built-in model reader with that name."""
    if callable(reader):
        return reader
    if reader not in MODEL_READERS:
        raise ValueError(f"Unknown model reader `{reader}`, use one of {list(MODEL_READERS)}")
    return MODEL_READERS[reader]


def load_manifest(manifest_path: str) -> Dict[str, Any]:
    """Loads `manifest.json` written by `dbt compile`, `dbt run` or `dbt build`."""
    with open(manifest_path, "r", encoding="utf-8") as f:
        return cast(Dict[str, Any], json.load(f))


def parse_reverse_etl_specs(node: Dict[str, Any]) -> List[ReverseEtlSpec]:
    """Parses the `meta.reverse_etl` blocks of a manifest node.

    Args:
        node (Dict[str, Any]): A node from the `nodes` of the manifest.

    Returns:
        List[ReverseEtlSpec]: Parsed blocks, empty if the node declares none.

    Raises:
        ReverseEtlSpecError: If a block is not a mapping, has unknown fields or invalid values.
    """
    model_name = node.get("name", "")
    meta = (node.get("config") or {}).get("meta") or {}
    blocks = meta.get(REVERSE_ETL_META_KEY)
    if blocks is None:
        blocks = (node.get("meta") or {}).get(REVERSE_ETL_META_KEY)
    if blocks is None:
        return []
    if isinstance(blocks, dict):
        blocks = [blocks]
    if not isinstance(blocks, list):
        raise ReverseEtlSpecError(model_name, "must be a list of mappings")
    known_fields = {f.name for f in dataclasses.fields(ReverseEtlSpec)}
    specs: List[ReverseEtlSpec] = []
    for block in blocks:
        if not isinstance(block, dict):
            raise ReverseEtlSpecError(model_name, "must be a list of mappings")
        unknown = set(block) - known_fields
        if unknown:
            raise ReverseEtlSpecError(model_name, f"unknown fields {sorted(unknown)}")
        if "destination" not in block:
            raise ReverseEtlSpecError(model_name, "`destination` is required")
        spec = ReverseEtlSpec(**block)
        validate_reverse_etl_spec(model_name, spec)
        specs.append(spec)
    return specs


def validate_reverse_etl_spec(model_name: str, spec: ReverseEtlSpec) -> None:
    """Rejects blocks that cannot run or that would lose data.

    Raises:
        ReverseEtlSpecError: If the block is invalid.
    """

    def fail(msg: str) -> None:
        raise ReverseEtlSpecError(model_name, msg)

    disposition = get_disposition(spec.write_disposition)
    if disposition not in WRITE_DISPOSITIONS:
        fail(f"`write_disposition` {disposition} is not supported, use {WRITE_DISPOSITIONS}")
    if disposition == "replace" and spec.incremental:
        fail("`incremental` with `write_disposition: replace` would keep the new rows only")
    strategy = (
        spec.write_disposition.get("strategy") if isinstance(spec.write_disposition, dict) else None
    )
    if disposition == "merge" and strategy != "scd2" and not spec.primary_key:
        fail("`write_disposition: merge` needs `primary_key`")
    if spec.replace_strategy not in REPLACE_STRATEGIES:
        fail(
            f"`replace_strategy` {spec.replace_strategy} is not supported, use {REPLACE_STRATEGIES}"
        )
    if spec.loader_file_format and spec.loader_file_format not in LOADER_FILE_FORMATS:
        fail(
            f"`loader_file_format` {spec.loader_file_format} is not supported, use"
            f" {sorted(LOADER_FILE_FORMATS)}"
        )
    if spec.incremental is not None:
        if not isinstance(spec.incremental, dict) or not spec.incremental.get("cursor_path"):
            fail("`incremental` needs `cursor_path`")
        try:
            dlt.sources.incremental(**spec.incremental)
        except Exception as ex:
            fail(f"`incremental`: {ex}")


def get_disposition(write_disposition: TWriteDispositionConfig) -> str:
    """Returns the name of a write disposition given as a name or a dictionary."""
    if isinstance(write_disposition, dict):
        return write_disposition.get("disposition", "")
    return write_disposition


def get_reverse_etl_jobs(
    manifest: Dict[str, Any],
    select: Optional[Sequence[str]] = None,
    destination: Optional[str] = None,
    engine: Optional[str] = None,
) -> List[ReverseEtlJob]:
    """Finds reverse ETL jobs declared on models of a dbt manifest.

    Args:
        manifest (Dict[str, Any]): Parsed `manifest.json`.
        select (Sequence[str], optional): Model names, unique ids or `tag:<tag>` selectors.
            Defaults to all models.
        destination (str, optional): Only jobs with this destination.
        engine (str, optional): Only jobs with this `engine`.

    Returns:
        List[ReverseEtlJob]: Jobs in manifest order.

    Raises:
        ReverseEtlSpecError: If a block of a selected model is invalid.
    """
    jobs: List[ReverseEtlJob] = []
    for node in manifest.get("nodes", {}).values():
        if node.get("resource_type") != "model":
            continue
        if select and not _is_node_selected(node, select):
            continue
        config = node.get("config") or {}
        for spec in parse_reverse_etl_specs(node):
            if destination and spec.destination != destination:
                continue
            if engine and spec.engine != engine:
                continue
            jobs.append(
                ReverseEtlJob(
                    model_name=node["name"],
                    unique_id=node["unique_id"],
                    database=node["database"],
                    schema=node["schema"],
                    identifier=node.get("alias") or node["name"],
                    materialized=config.get("materialized") or "view",
                    spec=spec,
                )
            )
    return jobs


def run_reverse_etl_job(
    job: ReverseEtlJob,
    pipeline: Optional[dlt.Pipeline] = None,
    reader: Union[str, TModelReader] = "sql_database",
    template_vars: Optional[Dict[str, Any]] = None,
    full_refresh: bool = False,
) -> LoadInfo:
    """Copies the model of `job` into the destination.

    Args:
        job (ReverseEtlJob): The job to run.
        pipeline (dlt.Pipeline, optional): Pipeline that loads the data. Defaults to a pipeline
            named `job.pipeline_name` loading to the job destination and dataset. Set the
            `replace_strategy` of its destination to `job.get_replace_strategy()`.
        reader (Union[str, TModelReader]): A model reader or the name of a built-in one:
            `sql_database` or `bigquery`.
        template_vars (Dict[str, Any], optional): Variables of `row_filter`.
        full_refresh (bool): Read the whole model, without `row_filter` and the incremental
            cursor, and replace the destination table.

    Returns:
        LoadInfo: Information on the load.
    """
    if pipeline is None:
        destination_kwargs: Dict[str, Any] = {}
        if replace_strategy := job.get_replace_strategy(full_refresh):
            destination_kwargs["replace_strategy"] = replace_strategy
        pipeline = dlt.pipeline(
            pipeline_name=job.pipeline_name,
            destination=Destination.from_reference(job.spec.destination, **destination_kwargs),
            dataset_name=job.dataset_name,
        )
    return pipeline.run(
        job.create_resource(reader, template_vars, full_refresh),
        loader_file_format=job.spec.loader_file_format,
    )


def render_template(template: str, template_vars: Dict[str, Any]) -> str:
    """Renders `template` with Jinja if it contains template tags."""
    if "{{" not in template and "{%" not in template:
        return template
    try:
        import jinja2
    except ModuleNotFoundError:
        raise MissingDependencyException("Reverse ETL row_filter templates", ["jinja2"])
    # renders SQL, html escaping would corrupt quotes
    env = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False)  # nosec B701
    return env.from_string(template).render(**template_vars)


def generate_exposures(
    jobs: Iterable[ReverseEtlJob], owner: Dict[str, str], exposure_type: str = "application"
) -> Dict[str, Any]:
    """Generates dbt exposures of reverse ETL jobs so the lineage shows the copied tables.

    Args:
        jobs (Iterable[ReverseEtlJob]): Jobs to expose.
        owner (Dict[str, str]): Exposure owner, ie. `{"name": "data team", "email": "..."}`.
        exposure_type (str): dbt exposure type.

    Returns:
        Dict[str, Any]: Content of a dbt properties file with an `exposures` list.
    """
    exposures = []
    for job in jobs:
        exposures.append(
            {
                "name": job.pipeline_name,
                "label": f"{job.model_name} -> {job.spec.destination}",
                "type": exposure_type,
                "description": (
                    f"Copied by dlt to {job.spec.destination} table"
                    f" `{job.dataset_name}.{job.table_name}`."
                ),
                "depends_on": [f"ref('{job.model_name}')"],
                "owner": dict(owner),
                "meta": {"pipeline_name": job.pipeline_name},
            }
        )
    return {"version": 2, "exposures": exposures}


def _add_row_filter(row_filter: str, query: Any, table: Any, incremental: Any, engine: Any) -> Any:
    from dlt.common.libs.sql_alchemy import sa

    return query.where(sa.text(row_filter))


def _is_node_selected(node: Dict[str, Any], selectors: Sequence[str]) -> bool:
    tags = set(node.get("tags") or []) | set((node.get("config") or {}).get("tags") or [])
    for selector in selectors:
        if selector.startswith("tag:"):
            if selector[4:] in tags:
                return True
        elif selector in (node.get("name"), node.get("unique_id")):
            return True
    return False


def parse_template_var(value: str) -> Tuple[str, str]:
    """Parses a `key=value` command line variable."""
    key, sep, var_value = value.partition("=")
    if not sep or not key:
        raise argparse.ArgumentTypeError(f"expected key=value, got `{value}`")
    return key, var_value


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Runs reverse ETL jobs of a dbt manifest from the command line."""
    parser = argparse.ArgumentParser(
        prog="python -m dlt.helpers.dbt.reverse_etl",
        description="Runs reverse ETL jobs declared in meta.reverse_etl of dbt models.",
    )
    parser.add_argument("--manifest", default=os.path.join("target", "manifest.json"))
    parser.add_argument("--select", nargs="*", help="model names, unique ids or tag:<tag>")
    parser.add_argument("--destination", help="only jobs with this destination")
    parser.add_argument("--engine", help="only jobs with this engine")
    parser.add_argument(
        "--reader",
        choices=list(MODEL_READERS),
        default="sql_database",
        help="reads the models from the warehouse",
    )
    parser.add_argument(
        "--var",
        action="append",
        default=[],
        type=parse_template_var,
        help="row_filter variable: key=value",
    )
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="print the plan, load nothing")
    parser.add_argument(
        "--exposures", metavar="OWNER_NAME", help="print dbt exposures of the selected jobs"
    )
    args = parser.parse_args(argv)

    try:
        jobs = get_reverse_etl_jobs(
            load_manifest(args.manifest),
            args.select,
            args.destination,
            args.engine,
        )
    except ReverseEtlSpecError as ex:
        print(str(ex), file=sys.stderr)  # noqa: T201
        return 2
    template_vars = dict(args.var)
    if args.exposures:
        exposures = generate_exposures(jobs, {"name": args.exposures})
        print(yaml.safe_dump(exposures, sort_keys=False))  # noqa: T201
        return 0
    failed = 0
    for job in jobs:
        if args.dry_run:
            print(json.dumps(job.get_plan(template_vars, args.full_refresh)))  # noqa: T201
            continue
        try:
            info = run_reverse_etl_job(
                job,
                reader=args.reader,
                template_vars=template_vars,
                full_refresh=args.full_refresh,
            )
            print(f"{job.unique_id}: {info}")  # noqa: T201
        except Exception as ex:
            failed += 1
            logger.exception(f"Reverse ETL of {job.unique_id} failed: {ex}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
