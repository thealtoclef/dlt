"""Table selection shared by the replication sources."""

import fnmatch
from typing import List, Optional, Sequence, Set, Tuple, Union

from dlt.common import logger
from dlt.sources.helpers.replication.exceptions import DataLossError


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


def select_discovered_tables(
    tables: Sequence[Tuple[Tuple[str, str], Optional[str]]],
    schema_name: str,
    scope: str,
    include_tables: Optional[Union[str, Sequence[str]]],
    exclude_tables: Optional[Union[str, Sequence[str]]],
    enrolled: Set[str],
) -> List[str]:
    """Select eligible tables in one schema without dropping enrolled tables."""
    rejections = {name: reason for (schema, name), reason in tables if schema == schema_name}
    for name in enrolled.difference(rejections):
        rejections[name] = f"Not returned by discovery in {scope}"
    selected = []
    for name in filter_tables(list(rejections), include_tables, exclude_tables):
        reason = rejections[name]
        if reason is None:
            selected.append(name)
        elif name in enrolled:
            raise DataLossError(
                f"Cannot continue replication of {schema_name}.{name}: {reason}. "
                "Resolve the reported issue or exclude the table explicitly."
            )
        else:
            logger.warning(f"Skipping {schema_name}.{name}: {reason}")
    if not selected:
        raise ValueError(f"No eligible tables selected in {scope}")
    return selected
