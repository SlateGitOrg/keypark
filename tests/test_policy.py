import random

import pytest

from keypark.consumer import ParkingConsumer
from keypark.errors import TransientError
from keypark.policy import RetryPolicy, backoff_delays

# base 1 s, cap 60 s, seed 9: uniform(0, min(60, 1 * 2**attempt)) for attempt 0..11, drawn in order
# from random.Random(9). Computed once from the documented formula and committed.
EXPECTED_SEED_9 = [
    0.463007, 0.746624, 0.554158, 6.932495, 0.102961, 16.089027,
    53.897878, 4.848879, 33.256228, 36.999003, 2.453746, 22.741176,
]  # fmt: skip


def test_backoff_delays_match_the_committed_list():
    got = backoff_delays(1.0, 60.0, 9, 12)
    assert [round(x, 6) for x in got] == EXPECTED_SEED_9


def test_no_delay_exceeds_its_ceiling_or_the_cap():
    delays = backoff_delays(1.0, 60.0, 9, 200)
    assert max(delays) <= 60.0
    for attempt, delay in enumerate(delays):
        assert 0.0 <= delay <= min(60.0, 2.0**attempt)


def test_ceiling_doubles_then_stops_at_the_cap_and_dependency_cap_is_longer():
    policy = RetryPolicy(base=1.0, cap=60.0, dependency_cap=600.0)
    assert [policy.ceiling("transient", a) for a in range(8)] == [1, 2, 4, 8, 16, 32, 60, 60]
    assert policy.ceiling("dependency", 9) == 512
    assert policy.ceiling("dependency", 10) == 600
    assert policy.ceiling("transient", 100_000) == 60  # no overflow


def test_exhausted():
    assert RetryPolicy(max_attempts=3).exhausted(3)
    assert not RetryPolicy(max_attempts=3).exhausted(2)
    assert not RetryPolicy(max_attempts=None).exhausted(10**9)


def test_consumer_retry_delays_equal_the_committed_list(rig):
    def always_failing(message, now):
        raise TransientError("503")

    rig.policy = RetryPolicy(base=1.0, cap=60.0, max_attempts=13)
    rig.rng = random.Random(9)
    consumer = ParkingConsumer(rig.log, always_failing, rig.clock, rig.dlq, rig.policy, rig.rng)
    rig.consumer = consumer
    rig.send("P1", "A01")
    rig.at(0.0)
    rig.settle()
    delays = [event.delay for event in consumer.retry_log]
    assert [round(d, 6) for d in delays] == EXPECTED_SEED_9
    assert max(delays) <= 60.0
    entry = rig.dlq.get("M0001")
    assert entry.attempts == 13 and entry.error_class == "transient"


def test_time_of_each_retry_is_previous_attempt_plus_delay(rig):
    def always_failing(message, now):
        raise TransientError("503")

    rig.policy = RetryPolicy(base=1.0, cap=60.0, max_attempts=4)
    rig.rng = random.Random(9)
    times: list[float] = []

    def handler(message, now):
        times.append(now)
        raise TransientError("503")

    consumer = ParkingConsumer(rig.log, handler, rig.clock, rig.dlq, rig.policy, rig.rng)
    rig.consumer = consumer
    rig.send("P1", "A01")
    rig.at(0.0)
    rig.settle()
    delays = EXPECTED_SEED_9[:3]
    assert times == pytest.approx([0.0, delays[0], delays[0] + delays[1], sum(delays)])
