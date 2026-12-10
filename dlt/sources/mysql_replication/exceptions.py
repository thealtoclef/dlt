from dlt.sources.helpers.replication.exceptions import DataLossError

__all__ = ["DataLossError", "StopReplication"]


class StopReplication(Exception):
    """Exception raised to stop replication processing."""
