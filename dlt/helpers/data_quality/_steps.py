import functools
from typing import Any, Dict, Iterator, List, Sequence, Tuple

from dlt.common.json import json
from dlt.common.schema import Schema
from dlt.common.schema.utils import is_dlt_table_or_column

TStepCall = Dict[str, Dict[str, Any]]
"""A call of a `pointblank.Validate` method: `{method: keyword arguments}`."""
COLUMN_ARGUMENTS = ("columns", "columns_subset", "column")
MATCH_REQUIRED_CARDINALITIES = ("many_to_one", "one_to_one")
"""Reference cardinalities that require each row of the declaring table to have a match."""


class ValidationSteps:
    """Calls of `pointblank.Validate` methods.

    Start from `steps` and chain the methods of `pointblank.Validate`. `validate` creates a
    `pointblank.Validate` of each table in the destination, makes the same calls and interrogates
    it. A step fails if any row fails.

    Example:
        >>> steps.col_vals_not_null(columns="email").rows_distinct(columns_subset=["email"])
    """

    def __init__(self, calls: Sequence[TStepCall] = ()) -> None:
        self.calls: List[TStepCall] = list(calls)

    def __getattr__(self, method: str) -> Any:
        if method.startswith("_"):
            raise AttributeError(method)
        return functools.partial(self._add_call, method)

    def _add_call(self, method: str, **arguments: Any) -> "ValidationSteps":
        return ValidationSteps([*self.calls, {method: arguments}])

    def merge(self, other: "ValidationSteps") -> "ValidationSteps":
        return ValidationSteps([*self.calls, *other.calls])

    def check_serializable(self) -> None:
        """Raises if the steps change when stored in the schema, ie. tuples."""
        try:
            stored = json.loads(json.dumps(self.calls))
        except TypeError as ex:
            stored = ex
        if stored != self.calls:
            raise ValueError(
                "Validation steps declared on a resource are stored in the schema as JSON and"
                f" must keep their value: {self!r}. Use lists and dictionaries instead of tuples,"
                " and pass steps with Python objects to `validate(tables=...)`."
            )

    def __iter__(self) -> Iterator[Tuple[str, Dict[str, Any]]]:
        for call in self.calls:
            method, arguments = next(iter(call.items()))
            yield method, dict(arguments)

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, ValidationSteps) and self.calls == other.calls

    def __repr__(self) -> str:
        return "steps" + "".join(
            f".{method}({', '.join(f'{k}={v!r}' for k, v in arguments.items())})"
            for method, arguments in self
        )


def get_step_columns(arguments: Dict[str, Any]) -> List[str]:
    for name in COLUMN_ARGUMENTS:
        columns = arguments.get(name)
        if isinstance(columns, str):
            return [columns]
        if columns:
            return [c for c in columns if isinstance(c, str)]
    return []


def get_schema_derived_steps(schema: Schema, table_name: str) -> ValidationSteps:
    """Derives steps from `nullable=False`, `unique` and primary key hints."""
    columns = get_data_columns(schema, table_name)
    primary_key = [name for name, column in columns.items() if column.get("primary_key")]
    derived = ValidationSteps()
    for name, column in columns.items():
        if column.get("nullable") is False or name in primary_key:
            derived = derived.col_vals_not_null(columns=name)
        if column.get("unique") and [name] != primary_key:
            derived = derived.rows_distinct(columns_subset=[name])
    if primary_key:
        derived = derived.rows_distinct(columns_subset=primary_key)
    return derived


def get_required_references(schema: Schema, table_name: str) -> List[Tuple[str, str, str]]:
    """Returns `(column, referenced table, referenced column)` of single column references that
    require a match in a table with data.
    """
    columns = get_data_columns(schema, table_name)
    tables_with_data = schema.data_table_names(seen_data_only=True)
    return [
        (reference["columns"][0], reference["referenced_table"], reference["referenced_columns"][0])
        for reference in schema.tables[table_name].get("references") or []
        if (reference.get("cardinality") or "many_to_one") in MATCH_REQUIRED_CARDINALITIES
        and reference["referenced_table"] in tables_with_data
        and len(reference["columns"]) == 1
        and reference["columns"][0] in columns
    ]


def get_data_columns(schema: Schema, table_name: str) -> Dict[str, Any]:
    return {
        name: column
        for name, column in schema.get_table_columns(table_name, include_incomplete=False).items()
        if not is_dlt_table_or_column(name, schema._dlt_tables_prefix)
    }


def merge_steps(declared: Sequence[ValidationSteps]) -> ValidationSteps:
    merged = ValidationSteps()
    for chain in declared:
        merged = merged.merge(chain)
    return merged


steps = ValidationSteps()
"""Starts a chain of validation steps, ie. `steps.col_vals_not_null(columns="email")`."""
