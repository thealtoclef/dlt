"""Table selection shared by the replication sources."""

import fnmatch
from typing import List, Optional, Sequence, Union

from dlt.common import logger


def filter_tables(
    table_names: Sequence[str],
    include_tables: Optional[Union[str, Sequence[str]]] = None,
    exclude_tables: Optional[Union[str, Sequence[str]]] = None,
) -> List[str]:
    """Returns the tables that match a glob in `include_tables` and none in `exclude_tables`.

    No `include_tables` includes every table. Order of `table_names` is kept.
    """
    includes = [include_tables] if isinstance(include_tables, str) else list(include_tables or [])
    excludes = [exclude_tables] if isinstance(exclude_tables, str) else list(exclude_tables or [])
    selected = [
        table
        for table in table_names
        if (not includes or any(fnmatch.fnmatch(table, p) for p in includes))
        and not any(fnmatch.fnmatch(table, p) for p in excludes)
    ]
    if includes or excludes:
        logger.info(f"Filtered {len(table_names)} tables to {len(selected)} tables")
    return selected
