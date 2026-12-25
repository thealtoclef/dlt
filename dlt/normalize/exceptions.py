from typing import List, Sequence

from dlt.common.exceptions import DltException
from dlt.common.metrics import DataWriterMetrics
from dlt.common.destination.exceptions import WithJobError


class NormalizeException(DltException):
    def __init__(self, msg: str) -> None:
        super().__init__(msg)


class NormalizeJobFailed(NormalizeException, WithJobError):
    def __init__(
        self,
        load_id: str,
        job_id: str,
        failed_message: str,
        writer_metrics: List[DataWriterMetrics],
    ) -> None:
        self.load_id = load_id
        self.job_id = job_id
        self.failed_message = failed_message
        self.writer_metrics = writer_metrics
        super().__init__(
            f"Job for `{job_id=:}` failed terminally in load with `{load_id=:}` with message:"
            f" {failed_message}."
        )


class TimestampOutOfRangeException(NormalizeException):
    def __init__(
        self,
        table_name: str,
        column_name: str,
        sample: Sequence[int],
        unit: str,
        reason: str,
    ) -> None:
        self.table_name = table_name
        self.column_name = column_name
        self.sample = sample
        self.unit = unit
        super().__init__(
            f"Column `{column_name}` of table `{table_name}` holds timestamps outside of the"
            f" destination range, ie. {list(sample)} in {unit} since the Unix epoch. {reason}"
        )
