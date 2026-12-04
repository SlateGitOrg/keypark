"""A deterministic runner: the feed, a consumer, the bed service, a simulated clock, operator
actions and one crash. Same scenario, consumer and seed always give the same run."""

import math
import random
from dataclasses import dataclass, field

from keypark.beds import BedService, PatientView
from keypark.clock import SimClock
from keypark.consumer import ConsumerBase, ParkingConsumer
from keypark.dlq import DeadLetterQueue
from keypark.feed import FeedInfo, build_feed
from keypark.log import PartitionedLog
from keypark.metrics import RunMetrics, compute_metrics, truth_snapshot
from keypark.naive import BlockingConsumer, SkipToDlqConsumer
from keypark.scenario import OperatorAction, Scenario

CONSUMER_KINDS = ("parked", "blocking", "skip")


def make_consumer(
    kind: str,
    scenario: Scenario,
    log: PartitionedLog,
    service: BedService,
    clock: SimClock,
    dlq: DeadLetterQueue,
    rng: random.Random,
) -> ConsumerBase:
    args = (log, service.apply, clock, dlq, scenario.retry, rng)
    if kind == "parked":
        return ParkingConsumer(*args)
    if kind == "blocking":
        return BlockingConsumer(*args)
    if kind == "skip":
        return SkipToDlqConsumer(*args, attempts=scenario.skip_attempts)
    raise ValueError(f"unknown consumer {kind!r}; choose one of {', '.join(CONSUMER_KINDS)}")


def apply_action(consumer: ConsumerBase, dlq: DeadLetterQueue, action: OperatorAction) -> None:
    if action.action == "replay_all":
        for entry in dlq.pending():
            if entry.error_class != "poison":
                consumer.replay(entry.control_id)
    elif action.action == "skip_poison":
        for entry in dlq.pending():
            if entry.error_class == "poison":
                consumer.skip(entry.control_id)
    elif action.action == "replay":
        consumer.replay(action.control_id or "")
    elif action.action == "skip":
        consumer.skip(action.control_id or "")


@dataclass
class RunResult:
    scenario: Scenario
    kind: str
    seed: int
    log: PartitionedLog
    info: FeedInfo
    service: BedService
    dlq: DeadLetterQueue
    consumer: ConsumerBase
    truth: dict[str, PatientView]
    metrics: RunMetrics
    end_time: float
    crashed: bool
    state_before_end_actions: dict[str, PatientView] = field(default_factory=dict)


def _crash_offset(scenario: Scenario, log: PartitionedLog) -> int | None:
    """First offset of the crash partition whose feed position reaches ``after_seq``."""
    spec = scenario.crash
    if spec is None:
        return None
    for offset in range(log.end_offset(spec.partition)):
        record = log.fetch(spec.partition, offset, until=float("inf"), limit=1)[0]
        if record.seq >= spec.after_seq:
            return offset
    return None


def run(
    scenario: Scenario,
    kind: str,
    seed: int,
    *,
    operator: tuple[OperatorAction, ...] | None = None,
    log_and_info: tuple[PartitionedLog, FeedInfo] | None = None,
) -> RunResult:
    """Run ``scenario``. ``operator`` replaces the scenario's own operator actions."""
    log, info = log_and_info or build_feed(scenario.feed, seed)
    service = BedService(scenario.failure_schedule(seed))
    clock = SimClock()
    dlq = DeadLetterQueue()
    rng = random.Random(seed)
    consumer = make_consumer(kind, scenario, log, service, clock, dlq, rng)

    actions = scenario.operator if operator is None else operator
    timed = sorted((a for a in actions if a.at is not None), key=lambda a: a.at or 0.0)
    at_end = [a for a in actions if a.at is None]
    crash_offset = _crash_offset(scenario, log)
    crashed = False
    before_end: dict[str, PatientView] = {}
    step = scenario.poll_interval

    while True:
        wake = consumer.next_wakeup()
        candidates = []
        if wake is not None:
            candidates.append(math.ceil(wake / step) * step)
        if timed:
            candidates.append(timed[0].at or 0.0)
        if not candidates:
            if not at_end:
                break
            before_end = service.snapshot()
            clock.set(max(clock.now(), 0.0))
            for action in at_end:
                apply_action(consumer, dlq, action)
            at_end = []
            consumer.poll()
            continue
        clock.set(max(min(candidates), clock.now()))
        while timed and timed[0].at is not None and timed[0].at <= clock.now():
            apply_action(consumer, dlq, timed.pop(0))
        consumer.poll()
        if crash_offset is not None and not crashed:
            assert scenario.crash is not None
            if consumer.position[scenario.crash.partition] > crash_offset:
                crashed = True
                clock.set(clock.now() + scenario.crash.restart_after)
                consumer = make_consumer(kind, scenario, log, service, clock, dlq, rng)

    truth = truth_snapshot(log)
    return RunResult(
        scenario=scenario,
        kind=kind,
        seed=seed,
        log=log,
        info=info,
        service=service,
        dlq=dlq,
        consumer=consumer,
        truth=truth,
        metrics=compute_metrics(log, service, dlq, info, truth),
        end_time=clock.now(),
        crashed=crashed,
        state_before_end_actions=before_end,
    )
