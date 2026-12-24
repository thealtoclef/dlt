"""Persist tables that require replacement following a change stream truncate."""

from typing import Any, Dict

from dlt.common import logger

RESNAPSHOT_STATE_KEY = "resnapshot_tables"


def request_resnapshot(resource_state: Dict[str, Any], table_name: str, reason: str) -> None:
    """Mark a table for replacement in the next run."""
    pending = resource_state.setdefault(RESNAPSHOT_STATE_KEY, {})
    if table_name not in pending:
        logger.warning(f"Table {table_name} is snapshotted again in the next run: {reason}")
    pending[table_name] = reason


def pending_resnapshots(resource_state: Dict[str, Any]) -> Dict[str, str]:
    return dict(resource_state.get(RESNAPSHOT_STATE_KEY) or {})


def clear_resnapshot(resource_state: Dict[str, Any], table_name: str) -> None:
    pending = resource_state.get(RESNAPSHOT_STATE_KEY)
    if pending is not None:
        pending.pop(table_name, None)
        if not pending:
            resource_state.pop(RESNAPSHOT_STATE_KEY)
