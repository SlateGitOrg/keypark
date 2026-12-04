"""Retry policy: exponential backoff with full jitter on a simulated clock."""

import random
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicy:
    """The delay before retry number ``attempt`` (0 for the first retry) is drawn from
    ``uniform(0, min(cap, base * 2**attempt))``. Dependency errors use ``dependency_cap``
    instead of ``cap``. ``max_attempts=None`` retries forever."""

    base: float = 1.0
    cap: float = 60.0
    dependency_cap: float = 600.0
    max_attempts: int | None = 12

    def ceiling(self, kind: str, attempt: int) -> float:
        cap = self.dependency_cap if kind == "dependency" else self.cap
        return min(cap, self.base * 2 ** min(attempt, 60))

    def delay(self, kind: str, attempt: int, rng: random.Random) -> float:
        return rng.uniform(0.0, self.ceiling(kind, attempt))

    def exhausted(self, attempts: int) -> bool:
        return self.max_attempts is not None and attempts >= self.max_attempts


def backoff_delays(base: float, cap: float, seed: int, count: int) -> list[float]:
    """The first ``count`` retry delays of one message under the documented formula."""
    rng = random.Random(seed)
    return [rng.uniform(0.0, min(cap, base * 2**attempt)) for attempt in range(count)]
