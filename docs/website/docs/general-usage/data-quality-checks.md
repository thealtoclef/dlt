---
title: Data validation
description: Validate loaded tables in the destination with Pointblank validation steps declared on your resources
keywords: [data quality, validation, checks, tests, pointblank, ibis, primary key, references]
---
# Data validation

dlt validates the tables of a dataset after they are loaded with
[Pointblank](https://posit-dev.github.io/pointblank/), an open source validation library. You
write the validation steps with the chained methods of a Pointblank `Validate`, and dlt runs them
on the tables in the destination through their [Ibis expressions](dataset-access/dataset.md).

Install the `data-quality` extra:

```sh
pip install "dlt[data-quality]"
```

## Declare validation steps on your resources

In Pointblank, a validation starts from `pb.Validate(data=...)` and ends with `.interrogate()`.
In dlt you chain the same steps from `steps`: dlt creates the `pb.Validate` of each table and
interrogates it. Declare the steps with the `@with_validation` decorator, placed above
`@dlt.resource`:

```py
import dlt
from dlt.helpers.data_quality import steps, with_validation


@with_validation(
    steps.col_vals_not_null(columns="email").rows_distinct(columns_subset=["email"])
)
@dlt.resource(primary_key="id")
def customers():
    yield [{"id": 1, "email": "ann@example.com"}, {"id": 2, "email": None}]


@with_validation(
    steps.col_vals_in_set(columns="payment_method", set=["card", "cash", "voucher"])
    .col_vals_gt(columns="amount", value=0)
    .data_freshness(column="updated_at", max_age="1d")
)
@dlt.resource
def orders():
    yield [{"id": 1, "amount": 25.0, "payment_method": "crypto", "updated_at": "2026-12-01"}]
```

Any method of `pb.Validate` can be called with its keyword arguments, see the
[Pointblank reference](https://posit-dev.github.io/pointblank/reference/). Pointblank checks the
methods and arguments when the steps run.

The steps are stored in the schema with the other table hints, so any later run finds them. Their
arguments must be JSON values: use lists and dictionaries, not tuples. For a resource that you did
not write, for example a table of the `sql_database` source, call
`with_validation(source.resources["orders"], steps.col_vals_not_null(columns="id"))`.

Column names are normalized like the columns of the table, and nested columns use the names of
the flattened table, for example `address__city`.

### How a step passes or fails

dlt sets `data`, `tbl_name` and `label` of the `pb.Validate` of each table and no other options.
A step fails if any row fails. The results keep `n_failed` and `f_failed`, so you can tolerate
some failing rows in your own code.

## Validate the dataset

Load the data as usual, then pass the pipeline to `validate`:

```py notype
from dlt.helpers.data_quality import validate

pipeline = dlt.pipeline("shop", destination="duckdb")
pipeline.run([customers(), orders()])

info = validate(pipeline)
print(info)
```

```text
Validation of 5 step(s) in dataset shop_dataset, 3 failed
[fail] customers.email__col_vals_not_null: 1 of 2 failed
[fail] orders.payment_method__col_vals_in_set: 1 of 1 failed
[fail] orders.updated_at__data_freshness: 1 of 1 failed
[pass] customers.email__rows_distinct: 0 of 2 failed
[pass] orders.amount__col_vals_gt: 0 of 1 failed
```

Each step is named `<columns>__<method>`. Its outcome is `pass` or `fail`, `skip` for a
step with `active=False` and `error` for a step that Pointblank rejected or could not evaluate,
for example on a missing column.

`validate` also accepts a dataset, `validate(pipeline.dataset())`, and takes:

- `tables`: steps by table name for this run, ie. `{"orders": steps.rows_complete()}`. They are
  added to the declared steps. They are not stored in the schema, so they may hold Python
  objects, for example the `expr` function of `col_vals_expr`.
- `include_declared=False`: leave out the steps declared with `with_validation`.
- `include_schema_hints=True`: add steps derived from the schema. A primary key and `unique`
  columns get `rows_distinct`, primary key and `nullable=False` columns get `col_vals_not_null`.
  A single column `reference` gets a `<column>__references` step, a `col_vals_expr` that checks
  that each key has a match with a semi join in the destination.
- `raise_on_failed_steps=True`: raise `DataValidationFailed` after the results are stored.

dlt does not collect the failing rows, so steps that Pointblank runs as queries keep the rows in
the destination. Some steps read data into Python like they do in Pointblank: `col_vals_in_table`
reads the keys of `ref_table`, and with a list of `columns` the whole table, while `tbl_match` and
the steps that use an LLM read the rows they compare.

## Decide what a failed step does

`validate` does not raise when a step fails. Use the returned `ValidationInfo`:

```py
from dlt.helpers.data_quality import validate

info = validate(pipeline)
if info.has_failed_steps:
    print([step["step_name"] for step in info.failed_steps])
info.raise_on_failed_steps()
```

| Use                             | To get                                                      |
| ------------------------------- | ----------------------------------------------------------- |
| `print(info)`                   | The report: one line for each step, failed steps first      |
| `info.asstr(verbosity=1)`       | The report with the brief of each step                      |
| `info.failed_steps`             | The failed steps and steps with errors, one dictionary each |
| `info.raise_on_failed_steps()`  | `DataValidationFailed` if a step failed                     |
| `info.stored_results`           | A `dlt.Relation` with the rows that this run stored         |
| `info.get_validation("orders")` | The interrogated `pb.Validate` of a table                   |

`info.get_validation("orders").get_tabular_report()` shows the Pointblank report of the `orders`
table.

## Read stored results

Each `validate` run appends one row for each step to the `_dlt_validations` table of the
validated dataset. It loads them with a pipeline of its own, in the `_dlt_data_quality` schema, so
a pending package of your pipeline is never loaded by a validation. Pass `results_pipeline=` to
store them with another pipeline. `read_validations` returns the stored results, newest first:

```py
from dlt.helpers.data_quality import read_validations

history = read_validations(pipeline.dataset(), table="orders")
history.select("_dlt_load_id", "step_name", "outcome", "n", "n_failed").df()
```

The columns `assertion_type`, `brief`, `n`, `n_passed`, `n_failed`, `f_failed` and `eval_error`
hold the results of Pointblank. `warning`, `error` and `critical` hold the threshold levels that a
step with `thresholds` reached, they do not change its outcome. `validated_load_id` is the latest
load of the validated schema at the time of the run, and `step_id` identifies a step across runs.
