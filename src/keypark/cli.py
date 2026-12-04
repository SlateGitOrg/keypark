"""Command line: ``keypark simulate`` and ``keypark dlq list|replay``.

There is no server and no stored state. A run is a pure function of the scenario, the consumer
and the seed, so ``dlq list`` re-runs the scenario with the operator's scheduled actions turned
off and prints what is waiting in the dead-letter queue.
"""

from enum import StrEnum
from pathlib import Path
from typing import Annotated

import typer

from keypark.metrics import RunMetrics
from keypark.scenario import OperatorAction, load_scenario
from keypark.sim import RunResult, run

app = typer.Typer(help="Per-patient ordered retries for a hospital ADT feed.", no_args_is_help=True)
dlq_app = typer.Typer(help="Inspect and replay the dead-letter queue.", no_args_is_help=True)
app.add_typer(dlq_app, name="dlq")


class ConsumerKind(StrEnum):
    parked = "parked"
    blocking = "blocking"
    skip = "skip"


ConsumerOpt = Annotated[ConsumerKind, typer.Option("--consumer", help="parked, blocking or skip")]
SeedOpt = Annotated[int, typer.Option("--seed", help="Seed for the feed, faults and jitter.")]
ScenarioOpt = Annotated[
    Path | None, typer.Option("--scenario", help="Scenario TOML file (default: three days).")
]


def _scenario(path: Path | None):
    try:
        return load_scenario(path)
    except (OSError, ValueError, TypeError) as exc:
        typer.echo(f"cannot read scenario: {exc}", err=True)
        raise typer.Exit(2) from exc


def _summary_lines(result: RunResult) -> list[str]:
    m: RunMetrics = result.metrics
    rows = [
        ("consumer", result.kind),
        ("seed", result.seed),
        ("messages_in_feed", m.messages),
        ("messages_applied", m.applied),
        ("dead_lettered", m.dead_lettered),
        ("dlq_open_at_end", m.dlq_open),
        ("ghost_beds", m.ghost_beds),
        ("out_of_order", m.out_of_order),
        ("patients_differing_from_truth", m.patients_differing_from_truth),
        ("p50_latency_s", f"{m.latency_p50:.1f}"),
        ("p95_latency_s", f"{m.latency_p95:.1f}"),
        ("p95_latency_unaffected_s", f"{m.unaffected_p95:.1f}"),
    ]
    return [f"{name:<31}{value}" for name, value in rows]


@app.command()
def simulate(
    consumer: ConsumerOpt = ConsumerKind.parked,
    seed: SeedOpt = 9,
    scenario: ScenarioOpt = None,
) -> None:
    """Run the scenario with one consumer and print the summary."""
    result = run(_scenario(scenario), consumer.value, seed)
    typer.echo("\n".join(_summary_lines(result)))


@dlq_app.command("list")
def dlq_list(
    consumer: ConsumerOpt = ConsumerKind.parked,
    seed: SeedOpt = 9,
    scenario: ScenarioOpt = None,
    limit: Annotated[int, typer.Option("--limit", help="Rows to show (0 = all).")] = 0,
) -> None:
    """List what is waiting in the dead-letter queue when nobody intervenes."""
    result = run(_scenario(scenario), consumer.value, seed, operator=())
    entries = result.dlq.pending()
    typer.echo(
        f"{'control_id':<12}{'patient':<9}{'part':<6}{'offset':<8}{'error':<11}{'tries':<6}reason"
    )
    for entry in entries[: limit or None]:
        rec = entry.record
        typer.echo(
            f"{entry.control_id:<12}{rec.key:<9}{rec.partition:<6}{rec.offset:<8}"
            f"{entry.error_class:<11}{entry.attempts:<6}{entry.reason}"
        )
    typer.echo(f"{len(entries)} waiting")


@dlq_app.command("replay")
def dlq_replay(
    control_id: str,
    consumer: ConsumerOpt = ConsumerKind.parked,
    seed: SeedOpt = 9,
    scenario: ScenarioOpt = None,
) -> None:
    """Replay one dead-lettered message at the end of the run and show what changed."""
    loaded = _scenario(scenario)
    waiting = run(loaded, consumer.value, seed, operator=()).dlq.pending()
    if control_id not in {entry.control_id for entry in waiting}:
        typer.echo(f"{control_id} is not waiting in the dead-letter queue", err=True)
        raise typer.Exit(1)
    action = OperatorAction("replay", None, control_id)
    result = run(loaded, consumer.value, seed, operator=(action,))
    record = result.log.get(control_id)
    patient = record.key
    before = result.state_before_end_actions.get(patient)
    after = result.service.snapshot().get(patient)
    status = result.dlq.status(control_id)
    if status == "open":
        typer.echo(
            f"replayed {control_id} for patient {patient}: it failed again and is still "
            "waiting in the dead-letter queue"
        )
    else:
        typer.echo(
            f"replayed {control_id} for patient {patient}: dead-letter status is now {status}"
        )
    typer.echo(f"patient before: {before}")
    typer.echo(f"patient after:  {after}")
    mine = [r for r in result.log.feed_order() if r.key == patient]
    done = sum(1 for r in mine if result.service.has_applied(r.control_id))
    typer.echo(f"messages applied for this patient: {done} of {len(mine)}")
