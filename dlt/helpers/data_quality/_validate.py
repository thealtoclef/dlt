import dataclasses
import functools
from datetime import datetime, timezone  # noqa: I251
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union, cast

import dlt
from dlt.common import logger
from dlt.common.exceptions import DltException
from dlt.common.json import json
from dlt.common.pipeline import LoadInfo
from dlt.common.schema import Schema
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.common.utils import digest128
from dlt.extract import DltResource
from dlt.helpers.data_quality._steps import (
    COLUMN_ARGUMENTS,
    TStepCall,
    ValidationSteps,
    get_required_references,
    get_schema_derived_steps,
    get_step_columns,
    merge_steps,
)

TTablePlan = Tuple[Schema, str, Dict[str, TStepCall]]
"""Schema, table name and steps by their name."""

VALIDATION_HINT = "x-dlt-validation"
RESULTS_SCHEMA_NAME = "_dlt_data_quality"
RESULTS_TABLE_NAME = "_dlt_validations"
RESULTS_COLUMNS: TTableSchemaColumns = {
    "schema_name": {"data_type": "text"},
    "table_name": {"data_type": "text"},
    "step_name": {"data_type": "text"},
    "assertion_type": {"data_type": "text"},
    "columns": {"data_type": "text"},
    "brief": {"data_type": "text"},
    "outcome": {"data_type": "text"},
    "n": {"data_type": "bigint"},
    "n_passed": {"data_type": "bigint"},
    "n_failed": {"data_type": "bigint"},
    "f_failed": {"data_type": "double"},
    "warning": {"data_type": "bool"},
    "error": {"data_type": "bool"},
    "critical": {"data_type": "bool"},
    "eval_error": {"data_type": "text"},
    "step_id": {"data_type": "text"},
    "validated_load_id": {"data_type": "text"},
    "validated_at": {"data_type": "timestamp"},
}
FAILED_OUTCOMES = ("fail", "error")
OUTCOME_ORDER = {"error": 0, "fail": 1, "skip": 2, "pass": 3}


class DataValidationFailed(DltException):
    def __init__(self, info: "ValidationInfo") -> None:
        self.info = info
        lines = [line for line in info.get_step_lines() if line.startswith(("[fail]", "[error]"))]
        super().__init__(
            f"{len(info.failed_steps)} validation step(s) failed on dataset"
            f" `{info.dataset_name}`:\n"
            + "\n".join(lines)
        )


@dataclasses.dataclass
class ValidationInfo:
    """Results of one `validate` call, like `LoadInfo` is for `pipeline.run`."""

    dataset_name: str
    results: List[Dict[str, Any]]
    """One row for each step, as stored in `_dlt_validations`."""
    validations: Dict[Tuple[str, str], Any] = dataclasses.field(default_factory=dict)
    """Interrogated `pointblank.Validate` of each `(schema_name, table_name)`."""
    load_info: Optional[LoadInfo] = None
    """`LoadInfo` of the load that stored the results."""
    results_dataset: Optional[dlt.Dataset] = None

    @property
    def failed_steps(self) -> List[Dict[str, Any]]:
        return [r for r in self.results if r["outcome"] in FAILED_OUTCOMES]

    @property
    def has_failed_steps(self) -> bool:
        return bool(self.failed_steps)

    @property
    def stored_results(self) -> dlt.Relation:
        """Rows that this call stored in `_dlt_validations`."""
        if not self.load_info or not self.results_dataset:
            raise ValueError("The results of this validation were not stored")
        return self.results_dataset.table(RESULTS_TABLE_NAME).where(
            "_dlt_load_id", "in", list(self.load_info.loads_ids)
        )

    def get_validation(self, table_name: str, schema_name: Optional[str] = None) -> Any:
        """Returns the `pointblank.Validate` of a table, ie. for `get_tabular_report()`."""
        for (validated_schema, validated_table), validation in self.validations.items():
            if validated_table == table_name and schema_name in (None, validated_schema):
                return validation
        raise KeyError(f"Table `{table_name}` was not validated")

    def raise_on_failed_steps(self) -> None:
        """Raises `DataValidationFailed` if a step failed or could not be evaluated."""
        if self.has_failed_steps:
            raise DataValidationFailed(self)

    def get_step_lines(self, verbosity: int = 0) -> List[str]:
        lines = []
        for r in sorted(
            self.results,
            key=lambda r: (OUTCOME_ORDER[r["outcome"]], r["table_name"], r["step_name"]),
        ):
            if r["outcome"] == "error":
                detail = r["eval_error"]
            elif r["outcome"] == "skip":
                detail = "not active"
            else:
                detail = f"{r['n_failed']} of {r['n']} failed"
            lines.append(f"[{r['outcome']}] {r['table_name']}.{r['step_name']}: {detail}")
            if verbosity > 0 and r["brief"]:
                lines.append(f"    {r['brief']}")
        return lines

    def asstr(self, verbosity: int = 0) -> str:
        header = (
            f"Validation of {len(self.results)} step(s) in dataset {self.dataset_name},"
            f" {len(self.failed_steps)} failed"
        )
        return "\n".join([header, *self.get_step_lines(verbosity)])

    def __str__(self) -> str:
        return self.asstr()


def with_validation(*args: Any) -> Any:
    """Declares Pointblank validation steps on a resource.

    It is stored as a table hint in the schema. Use it as a decorator above `@dlt.resource`, or
    call it with the resource as the first argument to add steps to a resource that you did not
    write.

    Example:
        >>> @with_validation(steps.col_vals_not_null(columns="email").rows_distinct())
        ... @dlt.resource
        ... def customers(): ...
    """
    if args and isinstance(args[0], DltResource):
        return _apply_steps(args[0], *args[1:])
    if args and isinstance(args[0], dlt.sources.DltSource):
        raise ValueError("Validation steps validate tables, declare them on resources")
    return lambda resource: _apply_steps(resource, *args)


def get_declared_steps(schema: Schema, table_name: str) -> ValidationSteps:
    """Returns the steps declared with `with_validation` on a table."""
    declared = schema.tables[table_name].get(VALIDATION_HINT)
    return ValidationSteps(cast(List[TStepCall], declared or []))


def validate(
    pipeline_or_dataset: Union[dlt.Pipeline, dlt.Dataset],
    tables: Optional[Mapping[str, ValidationSteps]] = None,
    include_declared: bool = True,
    include_schema_hints: bool = False,
    results_pipeline: Optional[dlt.Pipeline] = None,
    raise_on_failed_steps: bool = False,
) -> ValidationInfo:
    """Validates the tables of a dataset with Pointblank in the destination and stores the results.

    Args:
        pipeline_or_dataset (Union[dlt.Pipeline, dlt.Dataset]): Pipeline or dataset to validate.
        tables (Mapping[str, ValidationSteps], optional): Steps by table name, added for this
            call. They replace declared steps with the same name.
        include_declared (bool): Run the steps declared with `with_validation`.
        include_schema_hints (bool): Run steps derived from primary keys, `unique`, `nullable`
            and `references` hints.
        results_pipeline (dlt.Pipeline, optional): Pipeline that stores the results. By default
            an internal pipeline stores them in the validated dataset.
        raise_on_failed_steps (bool): Raise `DataValidationFailed` after the results are stored
            if a step failed.

    Returns:
        ValidationInfo: Results of the steps and the `pointblank.Validate` of each table.
    """
    pipeline = pipeline_or_dataset if isinstance(pipeline_or_dataset, dlt.Pipeline) else None
    dataset = pipeline.dataset() if pipeline else cast(dlt.Dataset, pipeline_or_dataset)
    if results_pipeline is not None and results_pipeline.has_pending_data:
        raise ValueError(
            f"Pipeline `{results_pipeline.pipeline_name}` has pending packages that were not"
            " validated. Load them first, or store the results with another pipeline."
        )
    plans = _get_plans(dataset, tables, include_declared, include_schema_hints)
    if not plans:
        logger.warning(f"No validation steps to run on dataset `{dataset.dataset_name}`")
        return ValidationInfo(dataset.dataset_name, [])

    validated_at = datetime.now(timezone.utc)
    results: List[Dict[str, Any]] = []
    validations: Dict[Tuple[str, str], Any] = {}
    for schema, table_name, table_steps in plans:
        validated_load_id = dataset.latest_load_id(schema.name)
        result = functools.partial(
            _get_result,
            schema_name=schema.name,
            table_name=table_name,
            validated_load_id=validated_load_id,
        )
        validation, ranges, build_errors = _build_validation(
            dataset, schema, table_name, table_steps
        )
        # failing rows are not collected, they would be read out of the destination
        validation.interrogate(collect_extracts=False, collect_tbl_checked=False)
        validations[(schema.name, table_name)] = validation
        for step_name, start, end in ranges:
            results.append(result(step_name, validation.validation_info[start:end]))
        for step_name, (call, ex) in build_errors.items():
            results.append(result(step_name, [], call=call, build_error=ex))
    for r in results:
        r["validated_at"] = validated_at

    info = ValidationInfo(dataset.dataset_name, results, validations)
    info.load_info, info.results_dataset = _store_results(
        dataset, results, pipeline, results_pipeline
    )
    if raise_on_failed_steps:
        info.raise_on_failed_steps()
    return info


def read_validations(
    dataset: dlt.Dataset,
    table: Optional[str] = None,
    load_ids: Optional[Sequence[str]] = None,
) -> dlt.Relation:
    """Returns the stored validation results of a dataset, newest first.

    Args:
        dataset (dlt.Dataset): The validated dataset.
        table (str, optional): Return the results of this table only.
        load_ids (Sequence[str], optional): Return the results stored by these loads only.

    Returns:
        dlt.Relation: Rows of `_dlt_validations`.
    """
    relation = _get_results_dataset(dataset).table(RESULTS_TABLE_NAME)
    schema_names = [s.name for s in dataset.schemas if s.name != RESULTS_SCHEMA_NAME]
    relation = relation.where("schema_name", "in", schema_names)
    if table:
        relation = relation.where("table_name", "eq", table)
    if load_ids:
        relation = relation.where("_dlt_load_id", "in", list(load_ids))
    return relation.order_by("_dlt_load_id", "desc")


def _apply_steps(resource: DltResource, *declared_steps: ValidationSteps) -> DltResource:
    if not isinstance(resource, DltResource):
        raise ValueError(f"`with_validation` takes a resource, got `{type(resource).__name__}`")
    existing = ((resource._hints or {}).get("additional_table_hints") or {}).get(VALIDATION_HINT)
    declared = ValidationSteps(cast(List[TStepCall], existing or []))
    declared = declared.merge(merge_steps(declared_steps))
    declared.check_serializable()
    resource.apply_hints(additional_table_hints={VALIDATION_HINT: declared.calls})
    return resource


def _get_plans(
    dataset: dlt.Dataset,
    tables: Optional[Mapping[str, ValidationSteps]],
    include_declared: bool,
    include_schema_hints: bool,
) -> List[TTablePlan]:
    passed = dict(tables or {})
    plans = []
    for schema in dataset.schemas:
        if schema.name == RESULTS_SCHEMA_NAME:
            continue
        for table_name in schema.data_table_names(seen_data_only=True):
            table_steps: Dict[str, TStepCall] = {}
            add = functools.partial(_add_steps, table_steps, schema, table_name)
            if include_schema_hints:
                add(get_schema_derived_steps(schema, table_name))
                table_steps.update(_get_reference_steps(dataset, schema, table_name))
            if include_declared:
                add(get_declared_steps(schema, table_name))
            for name in list(passed):
                if _resolve_table(schema, name) == table_name:
                    add(passed.pop(name))
            if table_steps:
                plans.append((schema, table_name, table_steps))
    if passed:
        raise ValueError(f"Tables {sorted(passed)} have no data in `{dataset.dataset_name}`")
    return plans


def _get_reference_steps(
    dataset: dlt.Dataset, schema: Schema, table_name: str
) -> Dict[str, TStepCall]:
    """Checks with a semi join in the destination that each key of a reference has a match.

    Keys with a null are not checked.
    """
    steps: Dict[str, TStepCall] = {}
    for column, referenced_table, referenced_column in get_required_references(schema, table_name):
        referenced_keys = dataset.table(referenced_table).to_ibis()[referenced_column]
        steps[f"{column}__references"] = {
            "col_vals_expr": {
                "expr": functools.partial(_is_null_or_in, column, referenced_keys),
                "brief": (
                    f"Expect that `{column}` matches `{referenced_table}.{referenced_column}`."
                ),
            }
        }
    return steps


def _is_null_or_in(column: str, keys: Any, table: Any) -> Any:
    return table[column].isnull() | table[column].isin(keys)


def _add_steps(
    table_steps: Dict[str, TStepCall], schema: Schema, table_name: str, steps: ValidationSteps
) -> None:
    """Adds steps under their names, replacing steps of an earlier source."""
    added: Dict[str, TStepCall] = {}
    for method, arguments in steps:
        step_name = _get_step_name(schema, table_name, method, arguments)
        name, index = step_name, 2
        while name in added:
            name, index = f"{step_name}__{index}", index + 1
        added[name] = {method: arguments}
    table_steps.update(added)


def _get_step_name(schema: Schema, table_name: str, method: str, arguments: Dict[str, Any]) -> str:
    """`<columns>__<method>` with the column names of the schema."""
    columns = [_resolve_column(schema, table_name, c) for c in get_step_columns(arguments)]
    return "__".join([*columns, method])


def _build_validation(
    dataset: dlt.Dataset,
    schema: Schema,
    table_name: str,
    steps: Dict[str, TStepCall],
) -> Tuple[Any, List[Tuple[str, int, int]], Dict[str, Tuple[TStepCall, Exception]]]:
    """Makes the step calls on a `pointblank.Validate` of the table in the destination.

    Returns the `pointblank.Validate`, the range of `validation_info` of each step and the steps
    that Pointblank rejected, with their exception.
    """
    from dlt.common.libs.pointblank import Validate as PointblankValidate

    validation = PointblankValidate(
        data=dataset.table(table_name).to_ibis(),
        tbl_name=table_name,
        label=f"{schema.name}.{table_name}",
    )
    ranges = []
    errors: Dict[str, Tuple[TStepCall, Exception]] = {}
    for step_name, call in steps.items():
        start = len(validation.validation_info)
        try:
            method, arguments = _resolve_step(dataset, schema, table_name, call)
            validation = getattr(validation, method)(**arguments)
        except Exception as ex:
            errors[step_name] = (call, ex)
            continue
        ranges.append((step_name, start, len(validation.validation_info)))
    return validation, ranges, errors


def _resolve_step(
    dataset: dlt.Dataset, schema: Schema, table_name: str, call: TStepCall
) -> Tuple[str, Dict[str, Any]]:
    """Resolves column and table names of the schema, and `ref_table` to a table of the dataset."""
    method, arguments = _split_call(call)
    for name in COLUMN_ARGUMENTS:
        value = arguments.get(name)
        if isinstance(value, str):
            arguments[name] = _resolve_column(schema, table_name, value)
        elif isinstance(value, list):
            arguments[name] = [_resolve_column(schema, table_name, c) for c in value]
    ref_table = arguments.get("ref_table")
    if isinstance(ref_table, str):
        ref_table = _resolve_table(schema, ref_table)
        arguments["ref_table"] = dataset.table(ref_table).to_ibis()
        ref_column = arguments.get("ref_column")
        if isinstance(ref_column, str):
            arguments["ref_column"] = _resolve_column(schema, ref_table, ref_column)
        elif isinstance(ref_column, list):
            arguments["ref_column"] = [_resolve_column(schema, ref_table, c) for c in ref_column]
    return method, arguments


def _split_call(call: TStepCall) -> Tuple[str, Dict[str, Any]]:
    method, arguments = next(iter(call.items()))
    return method, dict(arguments)


def _resolve_column(schema: Schema, table_name: str, name: str) -> str:
    """Returns a column of the table: an exact name first, then a normalized path."""
    if name in schema.get_table_columns(table_name):
        return name
    return schema.naming.normalize_path(name)


def _resolve_table(schema: Schema, name: str) -> str:
    if name in schema.tables:
        return name
    return schema.naming.normalize_tables_path(name)


def _get_result(
    step_name: str,
    validation_steps: Sequence[Any],
    schema_name: str,
    table_name: str,
    validated_load_id: Optional[str],
    call: Optional[TStepCall] = None,
    build_error: Optional[Exception] = None,
) -> Dict[str, Any]:
    if call is not None and build_error is not None:
        method, arguments = _split_call(call)
        return {
            **{column: None for column in RESULTS_COLUMNS},
            "schema_name": schema_name,
            "table_name": table_name,
            "step_name": step_name,
            "assertion_type": method,
            "columns": ", ".join(get_step_columns(arguments)) or None,
            "outcome": "error",
            "eval_error": str(build_error),
            "step_id": _get_step_id(schema_name, table_name, step_name),
            "validated_load_id": validated_load_id,
        }
    errors = [str(s.eval_error) for s in validation_steps if s.eval_error]
    active = [s for s in validation_steps if s.active]
    if errors:
        outcome = "error"
    elif not active:
        outcome = "skip"
    else:
        outcome = "pass" if all(s.all_passed for s in active) else "fail"
    n = sum(s.n or 0 for s in validation_steps)
    n_failed = sum(s.n_failed or 0 for s in validation_steps)
    columns = [c for s in validation_steps for c in _as_list(s.column) if isinstance(c, str)]
    first = validation_steps[0]
    return {
        "schema_name": schema_name,
        "table_name": table_name,
        "step_name": step_name,
        "assertion_type": first.assertion_type,
        "columns": ", ".join(columns) or None,
        "brief": first.brief or first.autobrief,
        "outcome": outcome,
        "n": n,
        "n_passed": sum(s.n_passed or 0 for s in validation_steps),
        "n_failed": n_failed,
        "f_failed": n_failed / n if n else 0.0,
        "warning": _get_level(validation_steps, "warning"),
        "error": _get_level(validation_steps, "error"),
        "critical": _get_level(validation_steps, "critical"),
        "eval_error": "; ".join(errors) or None,
        "step_id": _get_step_id(schema_name, table_name, step_name),
        "validated_load_id": validated_load_id,
    }


def _get_level(validation_steps: Sequence[Any], level: str) -> Optional[bool]:
    """Returns if a threshold level of Pointblank was reached, `None` without thresholds."""
    values = [getattr(s, level) for s in validation_steps if getattr(s, level) is not None]
    return any(values) if values else None


def _get_step_id(schema_name: str, table_name: str, step_name: str) -> str:
    return digest128(json.dumps([schema_name, table_name, step_name]))


def _as_list(value: Any) -> List[Any]:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _get_results_dataset(dataset: dlt.Dataset) -> dlt.Dataset:
    results_dataset = dlt.dataset(
        dataset.destination, dataset.dataset_name, schema=RESULTS_SCHEMA_NAME
    )
    results_dataset._pipeline_name = dataset._pipeline_name
    return results_dataset


def _store_results(
    dataset: dlt.Dataset,
    results: List[Dict[str, Any]],
    pipeline: Optional[dlt.Pipeline],
    results_pipeline: Optional[dlt.Pipeline],
) -> Tuple[LoadInfo, dlt.Dataset]:
    run_kwargs: Dict[str, Any] = {}
    if results_pipeline is None:
        # an own pipeline never loads pending packages of the validated one
        results_pipeline = dlt.pipeline(
            f"_dlt_dq_{dataset.dataset_name}",
            destination=dataset.destination,
            dataset_name=dataset.dataset_name,
            pipelines_dir=pipeline.pipelines_dir if pipeline else None,
        ).drop()
        credentials = dataset.destination_client.config.credentials
        if credentials is not None:
            run_kwargs["credentials"] = credentials
    try:
        load_info = results_pipeline.run(
            dlt.resource(results, name=RESULTS_TABLE_NAME, columns=RESULTS_COLUMNS),
            schema=results_pipeline.schemas.get(RESULTS_SCHEMA_NAME) or Schema(RESULTS_SCHEMA_NAME),
            **run_kwargs,
        )
    finally:
        if pipeline:
            pipeline.activate()
    return load_info, results_pipeline.dataset(schema=RESULTS_SCHEMA_NAME)
