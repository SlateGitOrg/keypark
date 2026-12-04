"""A simulated clock: time only moves when the caller moves it."""


class SimClock:
    def __init__(self, start: float = 0.0) -> None:
        self._now = float(start)

    def now(self) -> float:
        return self._now

    def set(self, value: float) -> None:
        if value < self._now:
            raise ValueError(f"clock cannot go back from {self._now} to {value}")
        self._now = float(value)
