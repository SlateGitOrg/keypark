"""Scenario files: the feed, the faults, the retry policy, the crash and the operator's actions."""

import tomllib
from dataclasses import dataclass, field
from importlib import resources
from pathlib import Path

from keypark.beds import FailureSchedule
from keypark.feed import FeedConfig
from keypark.policy import RetryPolicy

ACTIONS = ("replay_all", "skip_poison", "replay", "skip")


@dataclass(frozen=True)
class OperatorAction:
    """``at`` is a simulated time in seconds; ``None`` means once the feed has been drained."""

    action: str
    at: float | None = None
    control_id: str | None = None

    def __post_init__(self) -> None:
        if self.action not in ACTIONS:
            raise ValueError(f"unknown operator action {self.action!r}")
        if self.action in ("replay", "skip") and not self.control_id:
            raise ValueError(f"action {self.action!r} needs a control id")


@dataclass(frozen=True)
class CrashSpec:
    """Crash the consumer once ``partition`` has read its first record whose position in the
    feed is ``after_seq`` or later, and restart it ``restart_after`` seconds later."""

    partition: int
    after_seq: int
    restart_after: float = 30.0


@dataclass(frozen=True)
class Scenario:
    name: str = "scenario"
    poll_interval: float = 1.0
    feed: FeedConfig = field(default_factory=FeedConfig)
    transient_rate: float = 0.03
    timeout_share: float = 0.34
    unmapped_until: dict[str, float] = field(default_factory=dict)
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    skip_attempts: int = 5
    crash: CrashSpec | None = None
    operator: tuple[OperatorAction, ...] = ()

    def failure_schedule(self, seed: int) -> FailureSchedule:
        return FailureSchedule(
            seed=seed,
            transient_rate=self.transient_rate,
            timeout_share=self.timeout_share,
            unmapped_until=dict(self.unmapped_until),
        )


def parse_scenario(data: dict) -> Scenario:
    feed = FeedConfig(**data.get("feed", {}))
    faults = data.get("faults", {})
    unmapped = {
        ward: float(hours) * 3600 for ward, hours in faults.get("unmapped_until_hours", {}).items()
    }
    retry_data = dict(data.get("retry", {}))
    skip_attempts = int(retry_data.pop("skip_attempts", 5))
    crash = CrashSpec(**data["crash"]) if "crash" in data else None
    actions = []
    for item in data.get("operator", []):
        if "at_hour" in item:
            at = float(item["at_hour"]) * 3600
        elif item.get("at") == "end":
            at = None
        else:
            raise ValueError("an operator entry needs at_hour or at = 'end'")
        actions.append(OperatorAction(item["action"], at, item.get("control_id")))
    return Scenario(
        name=data.get("name", "scenario"),
        poll_interval=float(data.get("poll_interval", 1.0)),
        feed=feed,
        transient_rate=float(faults.get("transient_rate", 0.0)),
        timeout_share=float(faults.get("timeout_share", 0.34)),
        unmapped_until=unmapped,
        retry=RetryPolicy(**retry_data),
        skip_attempts=skip_attempts,
        crash=crash,
        operator=tuple(actions),
    )


def load_scenario(path: Path | None = None) -> Scenario:
    """Read a scenario TOML file, or the packaged three-day scenario when ``path`` is None."""
    if path is None:
        text = resources.files("keypark").joinpath("default_scenario.toml").read_text("utf-8")
    else:
        text = Path(path).read_text("utf-8")
    return parse_scenario(tomllib.loads(text))
