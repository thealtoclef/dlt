from dlt.sources.helpers.replication.exceptions import DataLossError


class NullKeyError(ValueError):
    """A row has NULL in a primary key column.

    Spanner allows NULL key values, but a merge cannot match them: `NULL = NULL` is not true in
    SQL, so updates and deletes of such a row would miss it in the destination. The replication
    stops instead of loading rows it cannot keep consistent.
    """


__all__ = ["DataLossError", "NullKeyError"]
