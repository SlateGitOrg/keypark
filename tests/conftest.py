import random
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from keypark.beds import BedService, FailureSchedule
from keypark.clock import SimClock
from keypark.consumer import ParkingConsumer
from keypark.dlq import DeadLetterQueue
from keypark.hl7 import Location, render_adt
from keypark.log import PartitionedLog
from keypark.policy import RetryPolicy

FIXTURES = Path(__file__).parent / "fixtures"
T0 = datetime(2026, 11, 5, 8, 0, 0)


def load_samples() -> list[str]:
    """The ten hand-written messages in ``fixtures/adt_samples.hl7``."""
    blocks: list[list[str]] = []
    for line in (FIXTURES / "adt_samples.hl7").read_text().splitlines():
        if line.startswith("###"):
            blocks.append([])
        else:
            blocks[-1].append(line)
    return ["\n".join(block) for block in blocks]


def make_message(
    control_id: str, patient: str, trigger: str, unit: str = "MED-1", at: float = 0.0
) -> str:
    return render_adt(
        control_id=control_id,
        trigger=trigger,
        patient_id=patient,
        family="DOE",
        given=patient,
        location=Location(unit, "1", "1"),
        event_time=T0 + timedelta(seconds=int(at)),
    )


class Rig:
    """A small log, bed service and consumer for hand-built scenarios."""

    def __init__(self, schedule: FailureSchedule | None = None, policy: RetryPolicy | None = None):
        self.log = PartitionedLog(2)
        self.service = BedService(schedule)
        self.clock = SimClock()
        self.dlq = DeadLetterQueue()
        self.policy = policy or RetryPolicy()
        self.rng = random.Random(9)
        self.consumer = self.new_consumer()
        self.count = 0

    def new_consumer(self) -> ParkingConsumer:
        return ParkingConsumer(
            self.log, self.service.apply, self.clock, self.dlq, self.policy, self.rng
        )

    def send(self, patient: str, trigger: str, unit: str = "MED-1", raw: str | None = None) -> str:
        self.count += 1
        cid = f"M{self.count:04d}"
        value = raw if raw is not None else make_message(cid, patient, trigger, unit)
        self.log.append(patient, cid, value, self.clock.now())
        return cid

    def at(self, t: float) -> None:
        self.clock.set(t)
        self.consumer.poll()

    def settle(self, limit: float = 1e7) -> None:
        """Advance to each retry wake-up until the consumer has nothing left to retry."""
        while True:
            wake = self.consumer.next_wakeup()
            if wake is None or wake > limit:
                return
            self.at(max(wake, self.clock.now()))


@pytest.fixture
def rig() -> Rig:
    return Rig()
