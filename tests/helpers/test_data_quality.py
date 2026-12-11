from datetime import datetime, timedelta, timezone  # noqa: I251
from typing import Any, Dict

import pytest

import dlt
from dlt.common.utils import uniq_id

pytest.importorskip("pointblank")

from dlt.helpers.data_quality import (  # noqa: E402
    RESULTS_SCHEMA_NAME,
    VALIDATION_HINT,
    DataValidationFailed,
    steps,
    ValidationInfo,
    ValidationSteps,
    read_validations,
    validate,
    with_validation,
)


@with_validation(steps.col_vals_not_null(columns="email").rows_distinct(columns_subset=["email"]))
@dlt.resource(primary_key="id")
def customers() -> Any:
    yield [
        {"id": 1, "email": "ann@example.com"},
        {"id": 2, "email": None},
        {"id": 3, "email": "cho@example.com"},
    ]


@with_validation(
    steps.col_vals_in_set(columns="paymentMethod", set=["card", "cash"]).col_vals_not_null(
        columns="address__city"
    )
)
@dlt.resource(
    references=[
        {"columns": ["customer_id"], "referenced_table": "customers", "referenced_columns": ["id"]}
    ]
)
def orders() -> Any:
    updated_at = datetime.now(timezone.utc) - timedelta(hours=2)
    yield [
        {"id": 1, "customer_id": 1, "paymentMethod": "card", "address": {"city": "Hanoi"}},
        {"id": 2, "customer_id": None, "paymentMethod": "cash", "address": {"city": None}},
        {"id": 3, "customer_id": 7, "paymentMethod": "crypto", "address": {"city": "Hue"}},
    ]
    yield [{"id": 4, "customer_id": 3, "paymentMethod": "card", "updated_at": updated_at}]


@pytest.fixture
def shop_pipeline() -> dlt.Pipeline:
    pipeline = dlt.pipeline(f"dq_{uniq_id()}", destination="duckdb", dev_mode=True)
    pipeline.run([customers(), orders()])
    return pipeline


def _get_outcomes(info: ValidationInfo) -> Dict[str, Any]:
    return {
        f"{r['table_name']}.{r['step_name']}": (r["outcome"], r["n_failed"]) for r in info.results
    }


def test_declare_validation() -> None:
    chained = steps.col_vals_between(columns="amount", left=0, right=10)
    chained = chained.rows_complete()
    assert list(chained) == [
        ("col_vals_between", {"columns": "amount", "left": 0, "right": 10}),
        ("rows_complete", {}),
    ]
    assert (
        repr(chained)
        == "steps.col_vals_between(columns='amount', left=0, right=10).rows_complete()"
    )
    assert chained == ValidationSteps(chained.calls)

    resource = with_validation(customers(), steps.rows_complete())
    assert resource.compute_table_schema()[VALIDATION_HINT] == [
        {"col_vals_not_null": {"columns": "email"}},
        {"rows_distinct": {"columns_subset": ["email"]}},
        {"rows_complete": {}},
    ]

    # declared steps must keep their value in the schema
    with pytest.raises(ValueError, match="stored in the schema"):
        with_validation(customers(), steps.col_vals_expr(expr=lambda t: t.id > 0))
    with pytest.raises(ValueError, match="stored in the schema"):
        with_validation(customers(), steps.col_vals_in_set(columns="id", set=(1, 2)))
    with pytest.raises(ValueError, match="takes a resource"):
        with_validation(steps.col_exists(columns="id"))(lambda: None)


def test_validate(shop_pipeline: dlt.Pipeline) -> None:
    info = validate(
        shop_pipeline,
        tables={
            "orders": (
                steps.data_freshness(column="updated_at", max_age="1d")
                .col_vals_gt(columns="id", value=0, active=False)
                .col_vals_expr(expr=lambda t: t.id < 10)
            )
        },
        include_schema_hints=True,
    )
    assert _get_outcomes(info) == {
        "customers.email__col_vals_not_null": ("fail", 1),
        "customers.email__rows_distinct": ("pass", 0),
        "customers.id__col_vals_not_null": ("pass", 0),
        "customers.id__rows_distinct": ("pass", 0),
        # the column name is normalized, the nested path is kept
        "orders.payment_method__col_vals_in_set": ("fail", 1),
        "orders.address__city__col_vals_not_null": ("fail", 2),
        # derived from the reference, the null key is not checked
        "orders.customer_id__references": ("fail", 1),
        "orders.updated_at__data_freshness": ("pass", 0),
        # an inactive step is skipped, not failed
        "orders.id__col_vals_gt": ("skip", 0),
        "orders.col_vals_expr": ("pass", 0),
    }
    assert len(info.failed_steps) == 4
    report = str(info).splitlines()
    assert (
        report[0] == f"Validation of 10 step(s) in dataset {shop_pipeline.dataset_name}, 4 failed"
    )
    assert report[1] == "[fail] customers.email__col_vals_not_null: 1 of 3 failed"
    assert "[skip] orders.id__col_vals_gt: not active" in report
    verbose = info.asstr(verbosity=1)
    assert "    Expect that all values in `email` should not be Null." in verbose
    assert "    Expect that `customer_id` matches `customers.id`." in verbose
    validation = info.get_validation("customers")
    assert [step.n_failed for step in validation.validation_info] == [0, 0, 1, 0]

    # results are stored with their own pipeline and schema
    assert dlt.current.pipeline() is shop_pipeline
    assert RESULTS_SCHEMA_NAME not in shop_pipeline.schemas
    assert len(info.stored_results.fetchall()) == 10
    stored = read_validations(shop_pipeline.dataset(), table="customers")
    assert {row[2] for row in stored.fetchall()} == {
        "email__col_vals_not_null",
        "email__rows_distinct",
        "id__col_vals_not_null",
        "id__rows_distinct",
    }

    # a dataset is validated and stored as well, results are appended
    info = validate(
        shop_pipeline.dataset(),
        include_declared=False,
        tables={"customers": steps.col_exists(columns="email")},
    )
    assert _get_outcomes(info) == {"customers.email__col_exists": ("pass", 0)}
    assert len(read_validations(shop_pipeline.dataset()).fetchall()) == 11
    assert read_validations(shop_pipeline.dataset()).fetchall()[0][2] == "email__col_exists"

    with pytest.raises(DataValidationFailed) as exc_info:
        validate(shop_pipeline, raise_on_failed_steps=True)
    assert len(exc_info.value.info.failed_steps) == 3
    assert str(exc_info.value).startswith("3 validation step(s) failed on dataset")

    # thresholds of a step are passed to Pointblank, which stores the reached levels
    info = validate(
        shop_pipeline,
        include_declared=False,
        tables={"customers": steps.col_vals_not_null(columns="email", thresholds={"warning": 1})},
    )
    (result,) = info.results
    assert (result["outcome"], result["warning"], result["error"]) == ("fail", True, None)


def test_validate_errors(shop_pipeline: dlt.Pipeline) -> None:
    info = validate(
        shop_pipeline,
        include_declared=False,
        tables={
            "customers": (
                steps.col_vals_gt(columns="missing", value=0)
                # Pointblank rejects unknown methods and arguments
                .col_vals_not_nul(columns="email").col_vals_gt(colums="id", value=0)
            )
        },
    )
    outcomes = {r["step_name"]: (r["outcome"], r["eval_error"]) for r in info.results}
    assert outcomes["missing__col_vals_gt"][0] == "error"
    assert "col_vals_not_nul" in outcomes["email__col_vals_not_nul"][1]
    assert "colums" in outcomes["col_vals_gt"][1]
    assert len(info.failed_steps) == 3
    assert len(info.stored_results.fetchall()) == 3

    with pytest.raises(ValueError, match="have no data"):
        validate(shop_pipeline, tables={"missing": steps.col_exists(columns="id")})

    # the results pipeline must not load packages that were not validated
    shop_pipeline.extract(customers())
    shop_pipeline.normalize()
    with pytest.raises(ValueError, match="pending packages"):
        validate(shop_pipeline, results_pipeline=shop_pipeline)
