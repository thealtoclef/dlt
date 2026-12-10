from dlt.sources.helpers.replication.exceptions import DataLossError

__all__ = ["DataLossError", "PublicationNotFoundError"]


class PublicationNotFoundError(Exception):
    """Exception raised when a publication does not exist."""
