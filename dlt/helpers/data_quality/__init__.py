"""Validate loaded tables with Pointblank, in the destination.

Declare Pointblank validation steps on resources and validate the dataset after the load:

    >>> from dlt.helpers.data_quality import steps, validate, with_validation
    >>> @with_validation(steps.col_vals_not_null(columns="email").rows_distinct())
    ... @dlt.resource
    ... def customers(): ...
    >>> info = validate(pipeline)
"""

from dlt.helpers.data_quality._steps import ValidationSteps, steps
from dlt.helpers.data_quality._validate import (
    RESULTS_SCHEMA_NAME,
    RESULTS_TABLE_NAME,
    VALIDATION_HINT,
    DataValidationFailed,
    ValidationInfo,
    get_declared_steps,
    read_validations,
    validate,
    with_validation,
)

__all__ = [
    "steps",
    "ValidationSteps",
    "with_validation",
    "validate",
    "read_validations",
    "ValidationInfo",
    "DataValidationFailed",
    "get_declared_steps",
    "VALIDATION_HINT",
    "RESULTS_SCHEMA_NAME",
    "RESULTS_TABLE_NAME",
]
