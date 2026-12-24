class DataLossError(Exception):
    """Raised when the saved replication position is no longer available on the source server.

    Changes between the saved position and the oldest position the server still retains are
    gone. Recover by resetting the pipeline state and taking a new initial snapshot.
    """
