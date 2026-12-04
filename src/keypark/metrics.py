"""What a run is judged on: ghost beds, ordering, latency and the dead-letter contents."""

import math
from dataclasses import dataclass

from keypark.beds import BedService, PatientView
from keypark.dlq import DeadLetterQueue
from keypark.feed import FeedInfo
from keypark.hl7 import ParseError, parse_adt
from keypark.log import PartitionedLog


def percentile(values: list[float], q: float) -> float:
    """Nearest-rank percentile of ``values`` (0 for an empty list)."""
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[max(0, math.ceil(q * len(ordered)) - 1)]


def truth_snapshot(log: PartitionedLog) -> dict[str, PatientView]:
    """Every well-formed message applied in feed order, with no faults."""
    service = BedService()
    for record in log.feed_order():
        try:
            service.apply(parse_adt(record.value), record.timestamp)
        except ParseError:
            continue
    return service.snapshot()


@dataclass(frozen=True)
class RunMetrics:
    messages: int
    applied: int
    dead_lettered: int
    dlq_open: int
    ghost_beds: int
    out_of_order: int
    patients_differing_from_truth: int
    latency_p50: float
    latency_p95: float
    unaffected_p50: float
    unaffected_p95: float


def ghost_beds(final: dict[str, PatientView], truth: dict[str, PatientView]) -> int:
    """Patients occupying a bed at the end whom the truth shows without one: discharged,
    cancelled or never admitted."""
    count = 0
    for patient_id, view in final.items():
        if view[0] == "admitted" and (
            patient_id not in truth or truth[patient_id][0] != "admitted"
        ):
            count += 1
    return count


def out_of_order(service: BedService, log: PartitionedLog) -> int:
    """Applications that happened after a later message of the same patient was applied."""
    highest: dict[str, int] = {}
    count = 0
    for event in service.ledger:
        seq = log.get(event.control_id).seq
        if seq < highest.get(event.patient_id, -1):
            count += 1
        else:
            highest[event.patient_id] = seq
    return count


def compute_metrics(
    log: PartitionedLog,
    service: BedService,
    dlq: DeadLetterQueue,
    info: FeedInfo,
    truth: dict[str, PatientView],
) -> RunMetrics:
    final = service.snapshot()
    all_latency: list[float] = []
    unaffected: list[float] = []
    for event in service.ledger:
        record = log.get(event.control_id)
        latency = event.time - record.timestamp
        all_latency.append(latency)
        if record.key not in info.icu_b_patients:
            unaffected.append(latency)
    differing = sum(1 for pid in set(final) | set(truth) if final.get(pid) != truth.get(pid))
    return RunMetrics(
        messages=len(log),
        applied=len(service.ledger),
        dead_lettered=len(dlq),
        dlq_open=len(dlq.pending()),
        ghost_beds=ghost_beds(final, truth),
        out_of_order=out_of_order(service, log),
        patients_differing_from_truth=differing,
        latency_p50=percentile(all_latency, 0.50),
        latency_p95=percentile(all_latency, 0.95),
        unaffected_p50=percentile(unaffected, 0.50),
        unaffected_p95=percentile(unaffected, 0.95),
    )
