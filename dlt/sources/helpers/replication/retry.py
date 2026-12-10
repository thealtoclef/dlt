"""Retries of transient errors inside a run.

dlt saves the resource state together with the extracted data at the end of the extract step,
and drops both when the step fails. A run that fails therefore starts over at the position saved
by the previous run. Retrying a failed read inside the run, from the position the read reached,
keeps the work done so far.
"""

import random
import time
from dataclasses import dataclass
from typing import Callable, Iterator, Tuple, Type, TypeVar, Union

from dlt.common import logger

T = TypeVar("T")

TRetryable = Union[Type[BaseException], Tuple[Type[BaseException], ...]]


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff with jitter.

    Attributes:
        attempts (int): Number of retries after the first failure. 0 disables retries.
        backoff (float): Delay before the first retry, in seconds.
        max_backoff (float): Upper bound of a delay, in seconds.
        factor (float): Growth of the delay per retry.
    """

    attempts: int = 3
    backoff: float = 1.0
    max_backoff: float = 30.0
    factor: float = 2.0

    def delay(self, retry: int) -> float:
        """Delay before retry number `retry` (0-based), with up to 50% jitter."""
        delay = min(self.max_backoff, self.backoff * self.factor**retry)
        return random.uniform(delay / 2, delay)

    def delays(self) -> Iterator[float]:
        for retry in range(self.attempts):
            yield self.delay(retry)


DEFAULT_RETRY_POLICY = RetryPolicy()
"""Default policy. `RetryPolicy` is frozen, so the instance is safe to share as a default."""


def call_with_retry(
    fn: Callable[[], T],
    retryable: TRetryable,
    policy: RetryPolicy,
    what: str,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Calls `fn` until it succeeds, retrying `retryable` errors as `policy` allows."""
    delays = policy.delays()
    retry = 0
    while True:
        try:
            return fn()
        except retryable as ex:
            delay = next(delays, None)
            if delay is None:
                raise
            retry += 1
            logger.warning(
                f"{what} failed (retry {retry} of {policy.attempts} in {delay:.1f}s): {ex}"
            )
            sleep(delay)
